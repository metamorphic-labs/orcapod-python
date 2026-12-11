"""Source node hierarchy for Pipeline and PipelineJob.

SourceNode — schema-only input-slot declaration.
SourceJobNode — execution variant that wraps a concrete StreamProtocol.
Both share SourceNodeBase which provides schema-based identity.
"""

from __future__ import annotations


import asyncio
import contextvars
import contextlib
import dataclasses
import functools
import json
import logging
import weakref
from abc import ABC, abstractmethod
from collections.abc import (
    AsyncIterator,
    Callable,
    Collection,
    Generator,
    Iterator,
    Mapping,
    Sequence,
)
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from orcapod import contexts
from orcapod.semantic_types.narrow_float_keys import (
    require_python_schema_without_narrow_float_keys,
)
from orcapod.core.nodes.marked_job_refusal import (
    RefusesWhenJobMarked,
    clean_up_after_refusal,
)
from orcapod.core.nodes.provenance_methods import ProvenanceMethods
from orcapod.config import OrcapodConfig
from orcapod.core.base import (
    ContentIdentifiableBase,
    TraceableBase,
    isolated_identity_hashes,
)
from orcapod.core.datagrams import Data, Tag
from orcapod.core.identity_chains import (
    IdentityChainsMixin,
    graph_hash,
    isolated_identity_chains,
    track_binding_dependency,
)
from orcapod.core.operators.drop_nulls import _without_none  # pyright: ignore[reportPrivateUsage]  # DropNulls' rule for removing None from a type, shared, never copied
from orcapod.core.sources.base import RootSource, table_is_rows
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.data_tags import data_tag_names
from orcapod.core.streams.base import (
    ZERO_ROW_INPUT_COLUMNS,
    CompleteStreamFeed,
    isolated_schema_predictions,
    keys_of_rows,
    reads_as_its_class,
    row_built_columns,
    system_tags_as_rows_give,
    stream_arrow_schema,
    schema_requires_io,
    typed_arrow_schemas,
    typed_zero_row_input,
    typed_zero_row_table,
)
from orcapod.core.streams.record_batch_input import InputChannel
from orcapod.core.streams.view import (
    ViewStatus,
    StreamView,
    head_of,
    preview_html,
)
from orcapod.core.streams.base import (
    check_head_size,
)
from orcapod.errors import SourceSpecMismatchError, UnboundSourceError
from orcapod.logical_types.canonical_form import declaration_form_schema
from orcapod.logical_types.user_class_identity import equivalent_hints
from orcapod.system_constants import constants
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.types import ColumnConfig, ContentHash, Schema
from orcapod.utils import arrow_utils
from orcapod.utils.arrow_utils import system_tag_column_names
from orcapod.utils.marked_job_guard import JobMark, MarkableJobProtocol
from orcapod.utils.schema_utils import (
    arrow_schema_identity,
    compute_schema_hash,
    declared_arrow_schema,
    require_names_not_system,
)

if TYPE_CHECKING:
    from orcapod.channels import WritableChannel
    from orcapod.core.output_bindings import OutputBindings
    from orcapod.core.streams.arrow_table_stream import WholeRead
    from orcapod.pipeline.job import PipelineJob
    from orcapod.pipeline.stored_source import StoredBindingDependency
    from orcapod.protocols.core_protocols import SourceProtocol, StreamProtocol
    from orcapod.protocols.core_protocols.streams import (
        RecordBatchInput,
        RecordBatchOutput,
    )
    from orcapod.protocols.hashing_protocols import (
        IdentityWalkProtocol,
        SemanticHasherProtocol,
    )
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol
    from orcapod.types.explanation import Explanation

logger = logging.getLogger(__name__)


def _type_text(data_type: Any) -> str:
    """Return *data_type* as it is written in an annotation (``int``, ``int | None``)."""
    return data_type.__name__ if isinstance(data_type, type) else str(data_type)


def _saved_type_description(text: str) -> str:
    """Name the type a saved type text stands for, for a message.

    A user class is named by its identity record (``user class 'mod.A' (dataclass)``),
    any other extension type by its extension name; other text is quoted as it is.

    Args:
        text: A saved type text, e.g. ``extension<mod.A@<sha>;<hex of metadata>>``.
    """
    start = text.find("extension<")
    if start < 0:
        return f"type {text!r}"
    name, _, rest = text[start + len("extension<") :].partition(";")
    try:
        metadata = json.loads(bytes.fromhex(rest.split(">", 1)[0]))
    except ValueError:  # not hex, or not JSON (UnicodeDecodeError is a ValueError)
        metadata = None
    identity = metadata.get("identity") if isinstance(metadata, dict) else None
    if isinstance(identity, dict) and isinstance(identity.get("name"), str):
        return f"user class {identity['name']!r} ({identity.get('kind', 'class')})"
    return f"extension type {name!r}"


def _is_narrower(declared: Any, given: Any) -> bool:
    """Return whether *given* is *declared* without its ``None`` member.

    ``int`` is narrower than ``int | None`` and ``int | str`` than ``int | str | None``;
    nothing else is (developer, November 14, 2026, ITL-1112). Structural classes of one
    identity are one type here as everywhere (``equivalent_hints``).

    Args:
        declared: The slot's declared Python type of a column.
        given: The bound source's Python type of that column.
    """
    return declared != given and equivalent_hints(_without_none(declared), given)


def _arrow_field_text(field: "pa.Field[Any]") -> str:
    """The Arrow type of ``field`` with its top-level nullability, for a message."""
    return f"{field.type}{'' if field.nullable else ' not null'}"


@dataclasses.dataclass(frozen=True)
class _DeclaredForm:
    """How the rows of a bound source become rows of the declared schema.

    The pipeline determines every node's schema (ITL-1112). A slot declaring
    ``x: int | None`` accepts a source of ``x: int`` and gives its rows as rows of
    ``x: int | None``: the same arrays under nullable fields. The source's system-tag
    columns take the slot's names (their values stay the source's own). As a stable
    convenience, not a guarantee (column order is not part of a node's schema), the
    columns come in the declared order: tags, data and source info as declared, the
    system tags source id first. Nothing else
    differs: values, types, source-info tokens and meta columns pass unchanged, so the
    rows equal those of a source of the declared schema with the same source id.

    Attributes:
        nullable: The columns declared ``T | None`` that the source gives as ``T``.
        renames: The source's system-tag column names, mapped to the declared ones.
        tag_order: The declared tag columns, in declared order.
        data_order: The declared data columns, in declared order.
        system_tag_order: The declared system-tag columns, source id then record id.
    """

    nullable: frozenset[str]
    renames: Mapping[str, str]
    tag_order: tuple[str, ...]
    data_order: tuple[str, ...]
    system_tag_order: tuple[str, str]

    def apply(self, table: pa.Table) -> pa.Table:
        """Return *table*'s arrays under the declared fields and system-tag names.

        Serves a whole stream table and a single row's tag or data table: columns that
        are not in the table are skipped.

        Args:
            table: Rows read from the bound source.

        Returns:
            The same arrays, with the columns in ``nullable`` flagged nullable, the
            columns in ``renames`` renamed, and the tag, system-tag, data and
            source-info columns in declared order within the positions each group
            holds.
        """
        schema = table.schema
        for position, field in enumerate(table.schema):
            if field.name in self.nullable:
                field = field.with_nullable(True)
            if field.name in self.renames:
                field = field.with_name(self.renames[field.name])
            schema = schema.set(position, field)  # pyright: ignore[reportUnknownMemberType]  # stubs leave Field unparametrized
        # Same arrays under the declared fields: no cast, so no value or type changes.
        table = pa.Table.from_arrays(table.columns, schema=schema)
        return table.select(self._declared_positions(table.column_names))

    def _declared_positions(self, names: list[str]) -> list[int]:
        """Return the column positions of *names* with each group in declared order.

        The tag columns, the system-tag pair, the data columns and the data columns'
        source-info columns each fill the positions their group holds, in declared
        order; every other column keeps its position.
        """
        position = {name: index for index, name in enumerate(names)}
        order = list(range(len(names)))
        source_info = tuple(f"{constants.SOURCE_PREFIX}{n}" for n in self.data_order)
        groups = (self.tag_order, self.system_tag_order, self.data_order, source_info)
        placed = _placed(order, position, groups)
        if len(set(placed)) == len(placed):
            return placed
        # A data-tag is in the tag group and the data group, and placing it twice
        # filled one position twice and lost another column (ITL-1420): place it with
        # the tags only. Only for this case, so no order that was a placement before
        # changes.
        tags = set(self.tag_order)
        data = tuple(n for n in self.data_order if n not in tags)
        return _placed(
            order, position, (self.tag_order, self.system_tag_order, data, source_info)
        )


def _placed(
    order: list[int], position: dict[str, int], groups: Sequence[Sequence[str]]
) -> list[int]:
    """``order`` with each group's present names filling its positions in group order.

    Args:
        order: The column positions to start from.
        position: Each column name's position.
        groups: Groups of names, each in the order to place them.

    Returns:
        A new list of positions.
    """
    placed = list(order)
    for group in groups:
        present = [name for name in group if name in position]
        for slot, name in zip(
            sorted(position[n] for n in present), present, strict=True
        ):
            placed[slot] = position[name]
    return placed


def _system_tag_columns(
    source: StreamProtocol, tag_names: Collection[str]
) -> tuple[list[str], list[str], list[str]]:
    """Return *source*'s source-id, record-id and any other system-tag columns.

    A root source, or a stream that keeps its system tags (a filter, a rename), has one
    of each; a stream that joins or merges inputs has one pair per input; a stream over a
    table without them (a raw ``ArrowTableStream``) has none. A slot accepts only the
    first, also as a pipeline's input (ITL-1126).

    Args:
        source: The stream being bound.
        tag_names: Its user tag columns.

    Returns:
        The source-id columns, the record-id columns, and every other system-tag
        column, which no slot declares.
    """
    names = [
        name
        for name in source.keys(columns={"system_tags": True})[0]
        if name not in tag_names
    ]
    source_id = f"{constants.SYSTEM_TAG_SOURCE_ID_PREFIX}{constants.BLOCK_SEPARATOR}"
    record_id = f"{constants.SYSTEM_TAG_RECORD_ID_PREFIX}{constants.BLOCK_SEPARATOR}"
    source_ids = [name for name in names if name.startswith(source_id)]
    record_ids = [name for name in names if name.startswith(record_id)]
    others = [name for name in names if name not in {*source_ids, *record_ids}]
    return source_ids, record_ids, others


def _one_system_tag_pair_issue(
    source_ids: list[str], record_ids: list[str], others: list[str]
) -> str:
    """Return why a source without exactly one system-tag pair is refused, and the remedy.

    Args:
        source_ids: The source's source-id system-tag columns.
        record_ids: The source's record-id system-tag columns.
        others: The source's other system-tag columns.
    """
    found = sorted(source_ids + record_ids + others)
    issue = (
        "a source must carry exactly one source-id and one record-id system-tag "
        f"column and no other, not {found}"
    )
    if not found:
        remedy = (
            "a stream without system-tag columns (a raw ArrowTableStream) cannot be "
            "bound or used as a pipeline's input; wrap its table as a source, e.g. "
            "ArrowTableSource(stream.as_table(), tag_columns=[...])"
        )
    elif len(source_ids) > 1 or len(record_ids) > 1:
        remedy = (
            "a joined or merged stream cannot be bound; make the join part of the "
            "pipeline, or store the joined stream and bind the stored source"
        )
    else:
        return issue
    return f"{issue}: {remedy} (binding such a stream is planned, ITL-1127)"


_TAG_ROLE = frozenset({"tag"})
_BOTH_ROLES = frozenset({"tag", "data"})


def _roles(
    name: str, tag_schema: Mapping[str, Any], data_schema: Mapping[str, Any]
) -> frozenset[str]:
    """Return the roles ``name`` has in a pair of schemas: ``"tag"``, ``"data"``, both, none.

    A name in both is a data-tag (ITL-1023): one column in both roles.
    """
    return frozenset(
        role
        for role, schema in (("tag", tag_schema), ("data", data_schema))
        if name in schema
    )


def _data_tag_role_hint(
    name: str,
    *,
    source_roles: frozenset[str],
    slot_roles: frozenset[str],
    source_plain_tags: list[str],
) -> str | None:
    """Explain a role difference that a data-tag on one side causes, with the remedy.

    The bind refuses every role difference (ITL-1142: strict for now). The missing and
    unexpected columns it lists do not say that one side holds the column as a
    data-tag, a tag and a data column of one name; this does, and names how to
    make the two agree (ITL-1022).

    Args:
        name: The column name.
        source_roles: The roles the column has in the source (see ``_roles``).
        slot_roles: The roles the column has in the slot.
        source_plain_tags: The source's plain tags, in tag order. ``tag_only_columns``
            lists every plain tag, so the remedy names the exact list that changes
            ``name`` only.

    Returns:
        The explanation, or ``None`` when the roles agree, when neither side holds the
        column as a data-tag, or when one side lacks the column altogether.
    """
    if source_roles == slot_roles or not source_roles or not slot_roles:
        return None
    if source_roles == _BOTH_ROLES:
        if slot_roles == _TAG_ROLE:
            remedy = (
                f"build the source with tag_only_columns={[*source_plain_tags, name]} "
                "to keep "
                f"it a plain tag, or declare the slot with {name!r} as both a tag and "
                "a data column"
            )
            slot_role = "a plain tag"
        else:
            remedy = (
                f"build the source without {name!r} in tag_columns, or declare the "
                f"slot with {name!r} as both a tag and a data column"
            )
            slot_role = "a data column only"
        return (
            f"{name!r} is a data-tag of the source (a tag and a data column of "
            f"one name) but {slot_role} of the slot: {remedy}"
        )
    if slot_roles == _BOTH_ROLES:
        # A declared tag is a data-tag unless ``tag_only_columns`` names it.
        others = [tag for tag in source_plain_tags if tag != name]
        tag_only = f"tag_only_columns={others}" if others else "no tag_only_columns"
        if source_roles == _TAG_ROLE:
            source_role = "a plain tag"
            remedy = (
                f"build the source with {tag_only} (a declared tag is a data-tag "
                f"unless named there), or declare the slot with {name!r} as a plain tag"
            )
        else:
            source_role = "a data column only"
            remedy = (
                f"build the source with {name!r} in tag_columns and {tag_only}, or "
                f"declare the slot with {name!r} as a data column only"
            )
        return (
            f"{name!r} is {source_role} of the source but a data-tag of the "
            f"slot (a tag and a data column of one name): {remedy}"
        )
    return None


def _columns_without_arrow_type(
    tag_schema: Mapping[str, Any], data_schema: Mapping[str, Any], converter: Any
) -> list[tuple[str, Any]]:
    """The declared columns whose Python type has no Arrow type (ITL-640).

    A slot's identity is its Arrow schema, so every column a slot declares in Python
    needs the Arrow type the data context's converter gives it. A column whose saved
    type is still text (a class this process has not registered, ITL-1138) is left out.

    Args:
        tag_schema: The declared tag schema.
        data_schema: The declared data schema.
        converter: The data context's type converter.

    Returns:
        ``(column, declared type)`` for every column the converter cannot map, tag
        columns first, each group in declared order.
    """
    missing: list[tuple[str, Any]] = []
    seen: set[str] = set()
    for schema in (tag_schema, data_schema):
        for name, python_type in schema.items():
            if name in seen or isinstance(python_type, str):
                continue
            seen.add(name)
            try:
                declared_arrow_schema({name: python_type}, converter)
            except (ValueError, TypeError):
                missing.append((name, python_type))
    return missing


def _no_arrow_type_error(slot: str, missing: list[tuple[str, Any]]) -> ValueError:
    """The error for a slot declaring columns that have no Arrow type (ITL-640).

    Args:
        slot: The slot's name, which the error reports.
        missing: ``(column, declared type)`` of each such column
            (``_columns_without_arrow_type``).

    Returns:
        The ``ValueError`` naming the slot, each column and its declared type.
    """
    described = ", ".join(f"{column!r} is declared {kind}" for column, kind in missing)
    verb = "has" if len(missing) == 1 else "have"
    return ValueError(
        f"slot {slot!r}: {described}, which {verb} no Arrow type. A slot's types "
        "need an Arrow type: its identity is its Arrow schema (ITL-640). Declare "
        "the column with a type Orcapod stores, or declare the slot with a "
        "pa.Schema or from a stream."
    )


def _require_stream_arrow_types(stream: Any, slot: str) -> None:
    """Refuse a slot made from a stream whose declared columns have no Arrow type.

    A stream that types its zero-row table gives the slot its Arrow types; one that
    cannot (``typed_zero_row_table`` is ``None``) gives the converter's types of its
    Python schema, which must exist, as for a slot declared in Python (ITL-640).

    Args:
        stream: The stream the slot is made from.
        slot: The slot's name, which the error reports.

    Raises:
        ValueError: If a declared column of ``stream`` has no Arrow type.
    """
    if isinstance(getattr(stream, "arrow_schemas", None), tuple):
        return
    if typed_zero_row_table(stream) is not None:
        return
    tag_schema, data_schema = stream.output_schema()
    missing = _columns_without_arrow_type(
        tag_schema, data_schema, stream.data_context.type_converter
    )
    if missing:
        raise _no_arrow_type_error(slot, missing)


class _ExecuteOutputFeed:
    """The record batches of a source node's own ``execute()`` output.

    The channel of the output stream ``execute()`` gives (ITL-1347, stage 2: the table
    a job hands on, already in the row-built form), built at the first read: one
    binding is read, at that moment. A batch is dropped once delivered.
    """

    def __init__(self, node: SourceNodeBase) -> None:
        """Make the feed; nothing is read until the first read.

        Args:
            node: The source node whose output it delivers.
        """
        self._node = node
        self._output: StreamProtocol | None = None
        self._feed: CompleteStreamFeed | None = None

    def _output_feed(self) -> CompleteStreamFeed:
        """The feed of the node's output stream, made on the first read."""
        if self._feed is None:
            self._output = self._node.execute()
            self._feed = CompleteStreamFeed(self._output)
        return self._feed

    async def next(self) -> pa.RecordBatch | None:
        """Return the next record batch of the node's output, or ``None`` at the end."""
        return await self._output_feed().next()

    def close(self) -> None:
        """Stop reading: the batches not read are dropped."""
        if self._feed is not None:
            self._feed.close()
        else:
            self._feed = _closed_feed(self._node)

    @property
    def opened_on(self) -> StreamProtocol | None:
        """The node's output stream once the channel's first read made it, else
        ``None``.

        Inspecting it never runs the node or takes its binding: the first read does
        (``open_channel``'s guarantee). An unread source-node channel so answers
        ``None``, and a conversion (``to_stream``) reads it like any other.
        """
        return self._feed.opened_on if self._feed is not None else None


def _closed_feed(node: SourceNodeBase) -> CompleteStreamFeed:
    """A feed closed before its first read: it reads nothing and delivers nothing."""
    feed = CompleteStreamFeed(node)
    feed.close()
    return feed


class SourceNodeBase(TraceableBase, IdentityChainsMixin, ABC):
    """Abstract base for SourceNode and SourceJobNode.

    Provides schema-based identity (content_hash, pipeline_hash) and
    shared properties.  Both sub-types carry identical schemas so their
    pipeline_hash() values always match; content_hash() diverges only
    when SourceJobNode has a concrete source bound.

    Args:
        name: The input-slot name used as the key in
            ``PipelineJob.bind(sources={name: source})``.
        tag_schema: Mapping of tag column names to Python types, or a ``pa.Schema``
            (then ``data_schema`` is one too): the slot holds exactly those Arrow
            types.
        data_schema: Mapping of data column names to Python types, or a ``pa.Schema``.
        data_context: Optional data context override.
        label: Optional display label override.
        config: Optional config override.
        arrow_schemas: The Arrow tag and data schemas of the slot's columns, when
            known (a slot made from a stream takes its stream's). ``None`` converts
            the declared Python types with the data context's type converter.
    """

    node_type = "source"

    def __init__(
        self,
        name: str,
        tag_schema: "Schema | pa.Schema",
        data_schema: "Schema | pa.Schema",
        data_context: str | contexts.DataContext | None = None,
        label: str | None = None,
        config: OrcapodConfig | None = None,
        arrow_schemas: "tuple[pa.Schema, pa.Schema] | None" = None,
        *,
        _inherited_types: bool = False,
    ) -> None:
        tag_names = (
            tag_schema.names if isinstance(tag_schema, pa.Schema) else tag_schema.keys()
        )
        data_names = (
            data_schema.names
            if isinstance(data_schema, pa.Schema)
            else data_schema.keys()
        )
        require_names_not_system((*tag_names, *data_names))
        super().__init__(label=label, data_context=data_context, config=config)
        if isinstance(tag_schema, pa.Schema) or isinstance(data_schema, pa.Schema):
            # A slot declared in Arrow holds exactly those types (ITL-640).
            if not (
                isinstance(tag_schema, pa.Schema) and isinstance(data_schema, pa.Schema)
            ):
                raise TypeError(
                    "declare both tag_schema and data_schema as pa.Schema, or both "
                    "as Python schemas"
                )
            if arrow_schemas is not None:
                raise ValueError(
                    "arrow_schemas is given by tag_schema and data_schema already"
                )
            converter = self.data_context.type_converter
            # Logical types in one form first: a field declared with its identifier
            # in ARROW:extension:* metadata is that logical type (ITL-640).
            tag_schema = declaration_form_schema(tag_schema, converter)
            data_schema = declaration_form_schema(data_schema, converter)
            arrow_schemas = (tag_schema, data_schema)
            tag_schema = Schema(converter.arrow_schema_to_python_schema(tag_schema))
            data_schema = Schema(converter.arrow_schema_to_python_schema(data_schema))
        elif not _inherited_types:
            converter = self.data_context.type_converter
            require_python_schema_without_narrow_float_keys(
                tag_schema, converter, data_schema
            )
        self._name = name
        self._default_source_name = False
        # Whether the slot's binding, or its missing binding, reads another job's
        # stored results: set from a concrete binding and kept while unbound, so a
        # report can name the ``node.stored_source()`` remedy.
        self._job_backed_binding = False
        self._tag_schema = tag_schema
        self._data_schema = data_schema
        # The Arrow types of the slot's columns, which its identity is built from
        # (ITL-640): those of the stream it was made from, or the conversion of the
        # declared Python types (``arrow_schemas``).
        self._given_arrow_schemas = arrow_schemas
        # A slot rebuilt from a saved job keeps the saved hashes (ITL-1138); see
        # ``_keep_saved``.
        self._saved_pipeline_hash: ContentHash | None = None
        # The saved Arrow type texts of an unresolved loaded slot (a column's class not
        # registered yet): while set, the one source of truth for the slot's column
        # types, from which ``_resolve`` derives the Arrow pair and the Python types
        # together (ITL-640).
        self._saved_arrow_texts: dict[str, Any] | None = None
        if arrow_schemas is None:
            missing = _columns_without_arrow_type(
                tag_schema, data_schema, self.data_context.type_converter
            )
            if missing:
                raise _no_arrow_type_error(name, missing)

    # ------------------------------------------------------------------
    # Rebuilt from a saved job
    # ------------------------------------------------------------------

    def _keep_saved(
        self,
        *,
        pipeline_hash: str | None,
        saved_types: Mapping[str, Mapping[str, str]],
        nullable: Mapping[str, Collection[str]],
    ) -> None:
        """Keep what a saved job recorded for this slot (ITL-1138, ITL-640).

        The slot returns the saved pipeline hash so its structure does not depend on
        what the loading process had registered.

        A slot whose saved types the load could not read whole (a user class nothing
        in this process has registered yet) is unresolved: its saved Arrow type texts
        become the one source of truth for its column types, every column (an
        ``int32`` stays ``int32``), until ``_resolve`` can read them all.

        Args:
            pipeline_hash: The saved pipeline hash text, or ``None`` if not saved.
            saved_types: The saved type texts, ``{"tag": {...}, "data": {...}}``.
            nullable: The saved nullable column names per role.
        """
        if pipeline_hash is not None:
            self._saved_pipeline_hash = ContentHash.from_string(pipeline_hash)
        if self._given_arrow_schemas is None or self._pending_columns():
            # One state: the texts hold the types, and the Arrow pair and the Python
            # types are both derived from them by ``_resolve``, together.
            self._given_arrow_schemas = None
            self._saved_arrow_texts = {
                "tag": dict(saved_types.get("tag", {})),
                "data": dict(saved_types.get("data", {})),
                "nullable": {role: list(names) for role, names in nullable.items()},
            }

    def _take_saved_state_of(self, other: "SourceNodeBase") -> None:
        """Keep the saved state of *other*, a slot of the same schema.

        The one way a copy of a slot takes it (``from_stream`` over a slot,
        ``from_slot``, ``as_node``, ...), so no copy drops a piece: the given Arrow
        schemas, the saved Arrow type texts of an unresolved slot (ITL-640) and the
        saved pipeline hash, which does not depend on the slot's name, are always
        kept. The label and automatic-name flag are kept when this slot has
        *other*'s name. Whether the missing binding read stored job results is kept
        while this slot is unbound; a concrete binding decides it itself.
        """
        self._saved_pipeline_hash = other._saved_pipeline_hash
        if not self._has_binding():
            self._job_backed_binding = other._job_backed_binding
        self._given_arrow_schemas = other._given_arrow_schemas
        if self._name == other._name:
            self._label = other._label
            self._default_source_name |= other._default_source_name
        self._saved_arrow_texts = other._saved_arrow_texts

    def _has_binding(self) -> bool:
        """Whether a concrete source is bound to this slot (never, for a plain slot)."""
        return False

    def _pending_columns(self) -> dict[str, str]:
        """The columns whose Python type is still their saved text, with their role.

        Derived, never kept: a column of an unresolved slot whose saved type this
        process cannot read as a Python type yet (ITL-1138).
        """
        return {
            name: role
            for role, schema in (("tag", self._tag_schema), ("data", self._data_schema))
            for name, value in schema.items()
            if isinstance(value, str)
        }

    def _resolve(self) -> bool:
        """Resolve an unresolved loaded slot, if its saved types can be read now.

        The one transition from unresolved to resolved (ITL-640; CodeRabbit on PR
        454): the Arrow pair is rebuilt from the saved Arrow type texts, the Python
        types are derived from the same texts, and both replace the slot's types
        together with the texts dropped, or nothing changes. A column saved as
        ``int32`` stays ``int32``: the Arrow types never come from Python types or
        converter defaults. Every reader of the slot's types (``arrow_schemas``, its
        identity, its system-tag names, ``_fit``, the saver) calls this first.

        Returns:
            Whether the slot is resolved (a slot that never was unresolved is).
        """
        texts = self._saved_arrow_texts
        if texts is None:
            return True
        # Local import: orcapod.pipeline imports the node modules.
        from orcapod.pipeline.serialization import (
            arrow_schema_from_texts,
            deserialize_schema,
        )

        converter = self.data_context.type_converter
        python: dict[str, dict[str, Any]] = {}
        arrow: list[pa.Schema] = []
        for role in ("tag", "data"):
            names = texts["nullable"][role]
            python[role] = deserialize_schema(texts[role], converter, nullable=names)
            if any(isinstance(value, str) for value in python[role].values()):
                return False
            try:
                arrow.append(arrow_schema_from_texts(texts[role], converter, names))
            except (ValueError, TypeError, KeyError):
                return False
        self._given_arrow_schemas = (arrow[0], arrow[1])
        self._tag_schema = Schema(
            python["tag"], optional_fields=self._tag_schema.optional_fields
        )
        self._data_schema = Schema(
            python["data"], optional_fields=self._data_schema.optional_fields
        )
        self._saved_arrow_texts = None
        # The system-tag names come from the schema hash, now of the resolved types.
        with contextlib.suppress(AttributeError):  # not computed yet
            del self._schema_hash_str
        self._invalidate_content_hash_cache()
        # A slot without a saved pipeline hash computed one from the type text.
        self._invalidate_pipeline_hash_cache()
        return True

    def _is_unresolved(self) -> bool:
        """Whether this loaded slot's saved types cannot be read yet (ITL-640)."""
        return not self._resolve()

    def saved_type_texts(self) -> dict[str, Any]:
        """The slot's column types as a saved file holds them: the one writer.

        ``{"tag": {...}, "data": {...}, "nullable": {...}}``, written by
        ``Pipeline.save`` as the slot's ``output_schema`` and its ``source_config``
        (and so by ``PipelineJob.save``, which embeds that pipeline). A resolved slot
        writes its own Arrow pair (``serialize_arrow_schemas``); an unresolved one its
        saved Arrow type texts and nullability as loaded, every column (an ``int32``
        stays ``int32``), never a conversion of its Python types (ITL-640; CodeRabbit
        on PR 454).
        """
        if self._resolve():
            from orcapod.pipeline.serialization import serialize_arrow_schemas

            return serialize_arrow_schemas(
                *self.arrow_schemas, self.data_context.type_converter
            )
        texts = self._saved_arrow_texts
        assert texts is not None  # unresolved
        return {
            "tag": dict(texts["tag"]),
            "data": dict(texts["data"]),
            "nullable": {
                role: list(names) for role, names in texts["nullable"].items()
            },
        }

    @property
    def _identity_hasher(self) -> SemanticHasherProtocol:
        """Use the slot's structural hasher for the walk."""
        return self.data_context.semantic_hasher

    def _identity_leaf(
        self, walk: IdentityWalkProtocol
    ) -> tuple[str, ContentHash | None]:
        """Use the declared slot name and follow the binding to a concrete source."""
        if not walk.include_sources:
            return self.name, None
        return self._binding_identity_leaf(walk, self._inspected_binding())

    def _binding_identity_leaf(
        self, walk: IdentityWalkProtocol, bound: StreamProtocol | None
    ) -> tuple[str, ContentHash | None]:
        """Resolve the source identity of a slot with the given binding."""
        if bound is None:
            return self.name, None
        if isinstance(bound, RootSource):
            return self.name, walk.binding_hash(bound)
        chains = walk.visit(bound)
        if chains.sources is None or isinstance(bound, SourceNodeBase):
            return self.name, chains.leaf_source
        return self.name, walk.binding_hash(bound)

    def _bound_stream(self) -> "StreamProtocol | None":
        """The concrete stream bound to this slot; a declaration has none."""
        return None

    def _inspected_binding(self) -> "StreamProtocol | None":
        """The bound stream as an inspection member reads it; a declaration has none.

        Unlike ``_bound_stream`` it refuses nothing on a marked job: it reads the
        binding, a declared fact, and calls no public member (ITL-2210).
        """
        return None

    def _schema_binding(self) -> _SourceBinding:
        """Return the binding used for schema and Python identity reads."""
        return self._inspected_binding(), None

    def content_hash(self, hasher=None) -> ContentHash:
        """Return the identity of the declared schema with the slot's live binding."""
        return IdentityChainsMixin.content_hash(self, hasher)

    def _object_hash(self) -> ContentHash:
        """Preserve the Python key identity shared by a bound slot and its stream."""
        bound, _ = self._schema_binding()
        if isinstance(bound, ContentIdentifiableBase):
            return bound._object_hash()
        return ContentIdentifiableBase.content_hash(self)

    def pipeline_hash(self, hasher=None) -> ContentHash:
        """Return the pipeline hash; a slot rebuilt from a saved job returns the saved one.

        A slot's saved type of a user class this process has not registered is text
        until a source is bound, so recomputing would give another value than the run's
        (ITL-1138), as for loaded function and operator nodes.
        """
        if self._saved_pipeline_hash is not None:
            return self._saved_pipeline_hash
        return super().pipeline_hash(hasher)

    # ------------------------------------------------------------------
    # Identity
    # ------------------------------------------------------------------

    @property
    def arrow_schemas(self) -> "tuple[pa.Schema, pa.Schema]":
        """The Arrow tag and data schemas of the slot's columns (ITL-640).

        A slot made from a stream holds the Arrow types of that stream's rows; a slot
        declared with Python types holds the data context's conversion of them. The
        slot's identity, and so every pipeline hash and stored path below it, is built
        from these schemas, and a bound source must have them.
        """
        if not self._resolve():
            # A loaded slot whose saved types cannot be read yet is unresolved: its
            # types are the saved ones, never converter defaults.
            raise ValueError(self._unresolved_message())
        if self._given_arrow_schemas is not None:
            return self._given_arrow_schemas
        converter = self.data_context.type_converter
        return (
            declared_arrow_schema(self._tag_schema, converter),
            declared_arrow_schema(self._data_schema, converter),
        )

    def _unresolved_message(self) -> str:
        """The error of a loaded slot whose saved Arrow types cannot be rebuilt yet."""
        pending = sorted(self._pending_columns()) or sorted(
            {
                **(self._saved_arrow_texts or {}).get("tag", {}),
                **(self._saved_arrow_texts or {}).get("data", {}),
            }
        )
        return (
            f"SourceNode {self._name!r} was loaded with columns {pending} whose saved "
            "types this process cannot read yet (a user class not registered): its "
            "Arrow types are the saved ones and cannot be rebuilt until the class is "
            "registered; bind a source of that class or define a function pod that "
            "uses it first."
        )

    def _schema_identity(self) -> Any:
        """The hashes of the slot's Arrow schemas: ``schema_utils.arrow_schema_identity``.

        A slot rebuilt from a saved job with a column whose class this process has not
        registered (ITL-1138) has no Arrow type for it yet: until the class is
        registered, the saved type text stands in, as the saved hashes do.
        """
        if not self._resolve():
            return (self._tag_schema, self._data_schema)
        return arrow_schema_identity(*self.arrow_schemas, self.data_context)

    def identity_structure(self) -> Any:
        """Return the content identity: ``("source_node", name, schema identity)``."""
        return ("source_node", self._name, self._schema_identity())

    def pipeline_identity_structure(self) -> Any:
        """Return the pipeline identity: the slot's Arrow schema identity (name-independent).

        Sources with equal Arrow schemas share the same DB table paths regardless
        of name; sources whose Arrow types differ do not (ITL-640).
        """
        return self._schema_identity()

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def name(self) -> str:
        """The input-slot name used as the key in ``PipelineJob.bind(sources={...})``."""
        return self._name

    def computed_label(self) -> str | None:
        """Resolve the node label to the slot name.

        Implements ``LabelableMixin.computed_label()`` so that ``self.label``
        resolves to the slot name without an explicit label assignment.

        Returns:
            The slot name.
        """
        return self.name

    @property
    def tag_schema(self) -> Schema:
        """Tag schema for this input slot (resolved first, ``_resolve``)."""
        self._resolve()
        return self._tag_schema

    @property
    def data_schema(self) -> Schema:
        """Data schema for this input slot (resolved first, ``_resolve``)."""
        self._resolve()
        return self._data_schema

    @functools.cached_property
    def _schema_hash_str(self) -> str:
        """Cached schema hash used for system-tag column naming.

        Produces the same hash that ``SourceStreamBuilder`` embeds in system-tag
        column names, making it possible to predict those names from the declared
        schemas alone without requiring a live source. Computed once and cached
        since ``_tag_schema`` and ``_data_schema`` are immutable after construction.

        Returns:
            Hex string schema hash.
        """
        if not self._resolve():
            # The saved type text stands in until the class is registered (ITL-1138).
            return self.data_context.semantic_hasher.hash_object(
                (self._tag_schema, self._data_schema)
            ).to_hex()
        tag_schema, data_schema = self.arrow_schemas
        return compute_schema_hash(tag_schema, data_schema, self.data_context)

    @property
    def node_uri(self) -> tuple[str, ...]:
        """Canonical URI tuple for this source node.

        Returns a tuple identifying this node as a named schema-only source slot.
        """
        return ("source_node", self._name)

    def explain(self) -> Explanation:
        """Say what the source bound here applies itself (``StreamBase.explain``).

        Returns:
            An ``Explanation``; for a slot with no source bound, that it has none.
        """
        self._refuse_if_job_marked("read a node of")
        from orcapod.core.streams.explain import explain

        return explain(self)

    @property
    def producer(self) -> None:
        """Source nodes have no producer pod — they are root nodes.

        Returns:
            Always ``None``.
        """
        return None

    @property
    def upstreams(self) -> "tuple[StreamProtocol, ...]":
        """Source nodes have no upstream streams — they are root nodes.

        Returns:
            Always an empty tuple.
        """
        return ()

    @upstreams.setter
    def upstreams(self, value: "tuple[StreamProtocol, ...]") -> None:
        self._refuse_if_job_marked("change a node of")
        if len(value) != 0:
            raise ValueError("SourceNode upstreams must be empty")

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return ``(tag_schema, data_schema)``.

        When ``columns.system_tags`` is ``True`` (or ``all_info=True``), the
        returned tag schema is extended with the two system-tag entries for this
        node's schema: the source id and the record id, both ``str``, the types every
        source's rows have (Arrow ``large_string``).
        Their names are deterministic from the declared schemas and match what a
        concrete source with the same schema would produce.

        Other ``ColumnConfig`` flags (``meta``, ``context``, ``source``,
        ``content_hash``, ``sort_by_tags``) are no-ops at the node level —
        consistent with ``ArrowTableStream.output_schema()`` which also ignores them.

        Args:
            columns: Column selection config.
            all_info: If ``True``, equivalent to ``ColumnConfig(system_tags=True)``
                for this method.

        Returns:
            Tuple of ``(tag_schema, data_schema)``.
        """
        columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
        # A loaded slot's Python types are derived from its saved texts (ITL-640).
        self._resolve()
        tag_schema = self._tag_schema
        if columns_config.system_tags:
            source_id_col, record_id_col = system_tag_column_names(
                self._schema_hash_str
            )
            tag_schema = Schema(
                {**dict(tag_schema), source_id_col: str, record_id_col: str}
            )
        return tag_schema, self._data_schema

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Return ``(tag_keys, data_keys)``.

        Derived from ``output_schema()`` to ensure the two methods are always
        consistent. See ``output_schema()`` for the full description of which
        ``ColumnConfig`` flags are honoured at the node level.

        Args:
            columns: Column selection config.
            all_info: If ``True``, include all available column groups.

        Returns:
            Tuple of ``(tag_column_names, data_column_names)``.
        """
        tag_schema, data_schema = self.output_schema(columns=columns, all_info=all_info)
        return tuple(tag_schema.keys()), tuple(data_schema.keys())

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    def validate(self, source: "StreamProtocol") -> None:
        """Check that *source* fits this slot's declared schema.

        The source's tag and data columns must have the declared names and roles, and
        each the declared Python type, or, where the slot declares ``T | None``, ``T``
        (ITL-1112). Those are what every downstream pipeline hash, and so every stored
        path, is built from, so a source that fits never moves one. Column order and
        ``optional_fields`` are not compared; neither enters the pipeline hash. The
        source must also carry exactly one source-id and one record-id system-tag
        column, which take the slot's names; a joined or merged stream, or one with no
        system tags, is refused (ITL-1126).

        Args:
            source: A concrete stream to validate.

        Raises:
            SourceSpecMismatchError: If a column is missing, unexpected, or of a type
                the declared one does not accept, or the source's system-tag columns
                are not exactly one source-id and one record-id column.
        """
        self._refuse_if_job_marked("read a node of")
        _ = self._fit(source)

    def _fit(self, source: "StreamProtocol") -> tuple[Schema, Schema, frozenset[str]]:
        """Check *source* against the declared schema, as ``validate`` describes.

        Args:
            source: A concrete stream to check.

        Returns:
            The source's tag and data schemas, and the names of the columns it gives as
            ``T`` where the slot declares ``T | None``.

        Raises:
            SourceSpecMismatchError: If *source* does not fit.
        """
        source_tag, source_data = source.output_schema()

        issues: list[str] = []
        # The one transition (ITL-640): a source being bound has registered the class
        # it holds, so a slot saved with that class resolves now, whole, or not at all.
        resolved = self._resolve()
        unrestored = self._pending_columns()
        texts = self._saved_arrow_texts or {"tag": {}, "data": {}}
        for name, role in unrestored.items():
            saved = _saved_type_description(texts[role][name])
            issues.append(
                f"{role} column {name!r} was saved as {saved}, which is not registered "
                "in this process, so the source cannot be checked against it: bind a "
                "source of that class (building one registers it) or define a function "
                "pod that uses it before binding"
            )
        if not resolved and not unrestored:
            # Every column has a Python type, but the saved Arrow types still cannot be
            # rebuilt: the slot is unresolved, never checked against substituted types.
            issues.append(self._unresolved_message())
        narrower: set[str] = set()
        # The Arrow types of the slot's and the source's columns, read once (ITL-640);
        # an unresolved slot has no Arrow schema to compare.
        compare_arrow = resolved
        source_arrow: dict[str, pa.Schema] = (
            dict(zip(("tag", "data"), typed_arrow_schemas(source)))
            if compare_arrow
            else {}
        )
        slot_arrow: dict[str, pa.Schema] = (
            dict(zip(("tag", "data"), self.arrow_schemas)) if compare_arrow else {}
        )
        for role, declared, given in (
            ("tag", self._tag_schema, source_tag),
            ("data", self._data_schema, source_data),
        ):
            missing = set(declared.keys()) - set(given.keys())
            extra = set(given.keys()) - set(declared.keys())
            if missing:
                issues.append(f"missing {role} columns: {sorted(missing)}")
            if extra:
                issues.append(f"unexpected {role} columns: {sorted(extra)}")
            for name in declared.keys():
                if name in unrestored:
                    continue
                if name not in given:
                    continue
                if equivalent_hints(given[name], declared[name]):
                    pass
                elif _is_narrower(declared[name], given[name]):
                    narrower.add(name)
                else:
                    if compare_arrow:
                        issue = self._arrow_type_issue(
                            role,
                            name,
                            slot_arrow[role],
                            source_arrow[role],
                            nested_only=True,
                        )
                        if issue is not None:
                            issues.append(issue)
                            continue
                    issues.append(
                        f"{role} column {name!r} is declared "
                        f"{_type_text(declared[name])} but the source has "
                        f"{_type_text(given[name])}"
                    )
                    continue
                if not compare_arrow:
                    continue
                arrow_issue = self._arrow_type_issue(
                    role, name, slot_arrow[role], source_arrow[role]
                )
                if arrow_issue is not None:
                    issues.append(arrow_issue)

        # A name whose roles differ only because one side holds it as a data-tag
        # (a tag and a data column of one name) is refused like any role difference
        # (ITL-1142: strict for now); say so, and how to make the two agree (ITL-1022).
        for name in sorted(
            {*self._tag_schema, *self._data_schema, *source_tag, *source_data}
        ):
            hint = _data_tag_role_hint(
                name,
                source_roles=_roles(name, source_tag, source_data),
                slot_roles=_roles(name, self._tag_schema, self._data_schema),
                # ``tag_only_columns`` lists every plain tag, so a remedy keeps the
                # source's other plain tags plain.
                source_plain_tags=[tag for tag in source_tag if tag not in source_data],
            )
            if hint is not None:
                issues.append(hint)

        # The slot's rows carry one system-tag pair under the slot's names, which only
        # a source with exactly one pair can take. A joined or merged stream (one pair
        # per input) or a stream with none is refused (developer, November 14, 2026,
        # ITL-1126); binding one properly is ITL-1127.
        source_ids, record_ids, others = _system_tag_columns(source, source_tag.keys())
        if len(source_ids) != 1 or len(record_ids) != 1 or others:
            issues.append(_one_system_tag_pair_issue(source_ids, record_ids, others))
        else:
            # The pair must have the types the slot predicts for it (str, str).
            given_tags = source.output_schema(columns={"system_tags": True})[0]
            for name, declared_type in ((source_ids[0], str), (record_ids[0], str)):
                if given_tags[name] != declared_type:
                    issues.append(
                        f"system-tag column {name!r} is declared "
                        f"{_type_text(declared_type)} but the source has "
                        f"{_type_text(given_tags[name])}"
                    )

        if issues:
            raise SourceSpecMismatchError(
                f"SourceNode '{self._name}' is not compatible with the provided source. "
                + "; ".join(issues)
            )
        return source_tag, source_data, frozenset(narrower)

    def _arrow_type_issue(
        self,
        role: str,
        name: str,
        slot_schema: "pa.Schema",
        source_schema: "pa.Schema",
        *,
        nested_only: bool = False,
    ) -> str | None:
        """Compare one column's Arrow type in the slot and in *source* (ITL-640).

        The slot's identity is built from its Arrow schemas, so a source fits only
        with the same Arrow type, as ``hash_schema`` compares it (column order, large
        and non-large variants, list item names, dictionary encoding and field
        metadata aside), at every depth; the one difference accepted is a non-null
        column where the slot's column is nullable (``T`` into ``T | None``). Nested
        nullability must match exactly.

        Args:
            role: ``"tag"`` or ``"data"``.
            name: The column name.
            slot_schema: The slot's Arrow schema of that role.
            source_schema: The source's Arrow schema of that role.
            nested_only: Diagnose a nested flag mismatch only. A caller that
                already has a Python type error uses this mode.

        Returns:
            The issue text, or ``None`` when the types agree.
        """
        if name not in slot_schema.names or name not in source_schema.names:
            return None
        declared = slot_schema.field(name)
        given = source_schema.field(name)
        if declared.nullable and not given.nullable:
            given = given.with_nullable(True)
        hasher = self.data_context.arrow_hasher
        if not nested_only and hasher.hash_schema(
            pa.schema([declared])
        ) == hasher.hash_schema(pa.schema([given])):
            return None
        issue = (
            f"{role} column {name!r} has the Arrow type {_arrow_field_text(declared)} "
            f"in the slot but {_arrow_field_text(source_schema.field(name))} in the "
            "source"
        )
        if declared.nullable == given.nullable:
            paths = arrow_utils.nested_nullability_differences(
                declared.type, given.type
            )
            if paths:
                fields = ", ".join(repr(f"{name}.{path}") for path in paths)
                return (
                    f"{issue}. The Arrow types differ in the nullability of nested "
                    f"field {fields}. Declare the same nested flags on the slot and "
                    "source or drop the explicit non-null declaration."
                )
        if nested_only:
            return None
        if self._given_arrow_schemas is None:
            python_type = (self._tag_schema if role == "tag" else self._data_schema)[
                name
            ]
            issue += (
                f" (declared {_type_text(python_type)} means "
                f"{_arrow_field_text(declared)}; declare the slot from the source or "
                "with an Arrow schema)"
            )
        return issue

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        """Materialize stream as a PyArrow Table.

        Delegates to the concrete source (SourceJobNode), or raises for
        schema-only SourceNode.

        Args:
            columns: Column selection config.
            all_info: If True, include all metadata columns.

        Raises:
            UnboundSourceError: When no concrete data is available.
        """
        # Calling iter_data() will raise UnboundSourceError for SourceNode,
        # or delegate to concrete for SourceJobNode.
        # For SourceJobNode with a concrete source, delegate directly.
        raise UnboundSourceError(
            f"SourceNode '{self._name}' is not bound to a concrete source. "
            "Use PipelineJob.bind() to attach data before calling as_table()."
        )

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return no rows: an input slot holds no data until a source is bound.

        See ``StreamBase.head``.
        """
        check_head_size(n)
        return self._head_without_rows(
            ColumnConfig.handle_config(columns, all_info=all_info),
            ViewStatus.UNAVAILABLE,
            note="input slot; bind a source",
        )

    def _head_without_rows(
        self, config: ColumnConfig, status: ViewStatus, note: str | None = None
    ) -> StreamView:
        """Return a head with no rows: the slot's columns from its declared schema."""
        tag_schema, data_schema = self.output_schema(columns=config)
        table = arrow_utils.make_empty_table(
            {**tag_schema, **data_schema}, self.data_context.type_converter
        )
        return StreamView.without_rows(
            self, status, table, tag_columns=tuple(tag_schema.keys()), note=note
        )

    def _repr_html_(self) -> str:
        """Render ``head()`` in tag order for a notebook; never computes."""
        return preview_html(self)

    def run(self) -> StreamView:
        """Read the bound source's rows and return a ``StreamView`` of all of them.

        Does the work ``as_table()`` does (``StreamBase.run``): a ``SourceJobNode`` reads
        its bound source (polling or reading it as that source's own ``run()`` does), and
        an input slot with no source bound raises.

        Raises:
            UnboundSourceError: When no concrete source is bound.
        """
        table = self.as_table()
        return StreamView.of_rows(
            self,
            table,
            tag_columns=self.keys()[0],
            total_rows=table.num_rows,
            display_all_rows=False,
        )

    def open_channel(self) -> RecordBatchInput:
        """Open an input channel on this node's rows, for async computation (ITL-1347).

        The channel carries exactly this node's own ``execute()`` output: its rows,
        as the table a job builds from them, in Arrow record batches. Everything
        (the binding, the declared form, the column order, the source info) is read
        at the first read, from one binding; opening reads nothing. The description
        is this node. An unbound node's first read raises what reading it raises.

        Returns:
            The input channel.
        """
        self._refuse_if_job_marked("read a node of")
        return InputChannel(self, _ExecuteOutputFeed(self))

    async def async_iter_data(self):
        """Asynchronous iterator over (tag, data) pairs.

        Yields:
            tuple[TagProtocol, DataProtocol]: A ``(tag, data)`` pair from the
            concrete source.  Raises before yielding anything when unbound.

        Raises:
            UnboundSourceError: When no concrete data is available.
        """
        for pair in self.iter_data():
            yield pair

    # ------------------------------------------------------------------
    # Abstract
    # ------------------------------------------------------------------

    @abstractmethod
    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Yield ``(tag, data)`` pairs, or raise if data is unavailable."""
        ...

    def _rows_table(
        self,
    ) -> tuple[pa.Table, tuple[tuple[str, ...], tuple[str, ...]]] | None:
        """The table of this node's rows (``iter_data``) and the rows' keys, or ``None``.

        ``None`` here: a node that carries no data of its own hands on its rows
        (``RowsOnRead``), which raise what reading it raises. A bound job node gives
        its bound source's table when F of it is provably the rows' own table.
        """
        return None

    def arrow_schema(self) -> pa.Schema:
        """The Arrow schema of the columns this stream passes between job nodes.

        See ``stream_arrow_schema`` (ITL-1347): never reads, computes or polls a row.
        The columns are in the order of the node's rows (``_row_keys``).
        """
        return stream_arrow_schema(self, self._row_keys())

    def _row_keys(self) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """The tag and data keys of this node's rows: its own keys."""
        return self.keys()

    @property
    def arrow_types_declared(self) -> bool:
        """Whether ``arrow_schema()`` holds the rows' own Arrow types (ITL-1089, ITL-1347)."""
        return typed_zero_row_table(self) is not None

    def execute(
        self,
        *,
        observer: ExecutionObserverProtocol | None = None,
        read_columns: Collection[str] | None = None,
    ) -> StreamProtocol:
        """Execute this source node: read its source once and return its output stream.

        The source's table, as the table built from its rows would be
        (``StaticOutputOperatorPod._output_stream``), with this node's identity, built
        without making rows (ITL-1347, stage 2). The sync orchestrator hands it to every
        successor.

        Args:
            observer: Optional execution observer.
            read_columns: The data columns every successor reads, when the
                orchestrator knows them (``pipeline.column_demand``, ITL-1798); ``None``
                reads every column. A source that can scan fewer columns reads only
                these (and every tag and key column), and the output is the whole
                read's own stream, its rows read whole when first read
                (``whole_on_read``). An execution detail: no hash, schema, record id
                or stored row depends on it.

        Returns:
            The node's output stream.

        Raises:
            UnboundSourceError: When no concrete data is available.
        """
        self._refuse_if_job_marked("run")
        from orcapod.core.output_bindings import capture_output_bindings

        bindings = capture_output_bindings(self)
        node_label = self.label
        node_hash = graph_hash(self).to_string()
        if observer is not None:
            observer.on_node_start(node_label, node_hash)
        result = None
        if read_columns is not None:
            result = self._projected_output(read_columns, bindings)
        if result is None:
            result = self._whole_output(bindings)
        if observer is not None:
            observer.on_node_end(node_label, node_hash)
        return result

    def _whole_output(self, bindings: OutputBindings) -> StreamProtocol:
        """This node's output, its source read whole (``execute``).

        Args:
            bindings: The bindings at production.
        """
        from orcapod.core.operators.static_output_pod import (
            RowBuiltFormUnavailable,
            StaticOutputOperatorPod,
            rows_on_read,
        )

        # The table and keys of this node's rows, when F of the table is provably the
        # rows' own table; otherwise (a narrower bind) the rows, built when read.
        rows_table = self._rows_table()
        if rows_table is None:
            return rows_on_read(self.iter_data(), self, bindings=bindings)
        table, keys = rows_table
        try:
            return StaticOutputOperatorPod._output_stream(
                table, keys, self, bindings=bindings
            )
        except RowBuiltFormUnavailable:
            # The rows decide (read once, here), built when read, as on main.
            return rows_on_read(self.iter_data(), self, bindings=bindings)

    def _projected_output(
        self, read_columns: Collection[str], bindings: OutputBindings
    ) -> StreamProtocol | None:
        """This node's output read with only ``read_columns`` of its data, or ``None``.

        The output is main's own (``_output_stream``), its rows read whole when first
        read (``whole_on_read``), or, with no row, the narrowed read's zero-row output.

        Args:
            read_columns: The data columns the node's successors read.
            bindings: The bindings at production.
        """
        from orcapod.core.operators.static_output_pod import whole_on_read

        projected = self._projected_read(read_columns, bindings)
        if projected is None:
            return None
        narrow, loader = projected
        if loader is None:
            return narrow
        return whole_on_read(self, loader, bindings=bindings)

    def _projected_read(
        self, read_columns: Collection[str], bindings: OutputBindings
    ) -> tuple[StreamProtocol, WholeRead | None] | None:
        """The narrowed read and the node's whole read, or ``None``: read whole.

        ``None`` here: a node that carries no data of its own is read whole. A bound
        job node whose source can scan fewer columns reads only those (ITL-1798).

        Args:
            read_columns: The data columns the node's successors read.
            bindings: The bindings at production.
        """
        return None

    def _projected_batches(
        self, read_columns: Collection[str], bindings: OutputBindings
    ) -> tuple[Iterator[StreamProtocol], Callable[[int], WholeRead]] | None:
        """The narrowed read in batches and the way to the node's whole read, or ``None``.

        The async route's form of ``_projected_read``: the streams are read as they
        are asked for, one batch held at a time; the second member makes the node's
        whole read (``WholeRead``) from the row count sent. ``None`` here: a node that
        carries no data of its own is read whole.

        Args:
            read_columns: The data columns the node's successors read.
            bindings: The bindings at production.
        """
        return None

    def restricted_batches(
        self, columns: Sequence[str], rows: Collection[tuple[object, ...]]
    ) -> tuple[Iterator[StreamProtocol], WholeRead] | None:
        """This node's rows restricted to the key tuples ``rows`` of ``columns``, in
        batches, and its whole read (ITL-2256), or ``None``: read whole.

        ``None`` here: a node that carries no data of its own is read whole. A bound
        job node whose source restricts itself reads only those rows.
        """
        return None

    async def async_execute(
        self,
        output: "WritableChannel[tuple[TagProtocol, DataProtocol]]",
        *,
        observer: ExecutionObserverProtocol | None = None,
        read_columns: Collection[str] | None = None,
        key_restriction: tuple[Sequence[str], Collection[tuple[object, ...]]]
        | None = None,
    ) -> StreamProtocol | None:
        """Push all (tag, data) pairs to the output channel.

        Delegates to ``async_iter_data`` so that dynamic sources
        (e.g. ``PollingSource``) stream continuously without modification
        to this node.

        Args:
            output: Channel to write results to.
            observer: Optional execution observer.
            read_columns: As for ``execute`` (ITL-1798): a source that can scan fewer
                columns reads only these and sends the rows of that read, each
                without the unread data columns, which every successor drops. They
                are read and sent batch by batch, off the event loop, as the whole
                read's are (``async_iter_data``).
            key_restriction: The key columns and the key tuples the node's one
                successor, a join, can match (``pipeline.key_demand``, ITL-2256): a
                source that can restrict its read sends only the rows whose key
                columns hold one of the tuples, batch by batch, off the event loop.
                Not given with ``read_columns``.

        Returns:
            The node's whole output when the rows sent are a narrowed read's (main's
            ``RowsOnRead``, its rows read whole when first read: ``rows_on_read_of``):
            the node's output is that, never the narrowed rows sent, so a caller that
            collects the node's output takes it in their place. ``None`` when the
            rows sent are the node's whole output.

        Raises:
            UnboundSourceError: When no concrete data is available.
        """
        try:
            self._refuse_if_job_marked("run")
        except BaseException as error:
            # The output is closed, so no reader waits on a refused run (ITL-2210).
            await clean_up_after_refusal(error, lambda: output.close())
            raise
        from orcapod.core.operators.static_output_pod import rows_on_read_of
        from orcapod.core.output_bindings import capture_output_bindings

        node_label = self.label
        try:
            node_hash = graph_hash(self).to_string()
            if observer is not None:
                observer.on_node_start(node_label, node_hash)
            projected = None
            whole: StreamProtocol | None = None
            if key_restriction is not None:
                key_columns, key_rows = key_restriction
                restricted = await asyncio.to_thread(
                    self.restricted_batches, key_columns, key_rows
                )
                if restricted is not None:
                    restricted_streams, restricted_whole = restricted
                    bindings = capture_output_bindings(self)
                    _ = await _send_batches(restricted_streams, output)
                    # The node's output is its whole read, never the restricted rows
                    # its successor received.
                    whole = rows_on_read_of(self, restricted_whole, bindings=bindings)
            elif read_columns is not None:
                bindings = capture_output_bindings(self)
                projected = await asyncio.to_thread(
                    self._projected_batches, read_columns, bindings
                )
                if projected is not None:
                    streams, whole_read = projected
                    sent = await _send_batches(streams, output)
                    if sent:
                        # Collected as this route collects a node's output: its rows,
                        # read whole when first read. With no row, the rows sent
                        # (none) are the node's output, as for the whole read.
                        whole = rows_on_read_of(
                            self, whole_read(sent), bindings=bindings
                        )
            if projected is None and whole is None:
                async for tag, data in self.async_iter_data():
                    await output.send((tag, data))
            if observer is not None:
                observer.on_node_end(node_label, node_hash)
            return whole
        finally:
            await output.close()

    # ------------------------------------------------------------------
    # Async execution on Arrow record batches (ITL-1347, stage 5a)
    # ------------------------------------------------------------------

    def batch_description(
        self, read_columns: Collection[str] | None = None
    ) -> StreamProtocol:
        """The stream that describes the record batches this node sends in a job.

        This node, unless ``read_columns`` (``pipeline.column_demand``, ITL-1798)
        leaves data columns out: the batches then hold only the columns every
        successor reads, and are described by this node's output without the others
        (its identity, pipeline hash and data context, with those keys and Arrow
        types). Every successor of such a node is a column selection that keeps only
        read columns, so it gives what it gives over the whole rows. Never reads a row:
        when the node cannot type its rows without rows, it describes itself, and
        sends whole batches.

        Args:
            read_columns: The data columns every successor reads, or ``None``.

        Returns:
            The describing stream: this node, or its narrowed output.
        """
        self._refuse_if_job_marked("read a node of")
        from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod

        if read_columns is None:
            return self
        unread = self._unread_columns(read_columns)
        if not unread:
            return self
        try:
            zero_rows = typed_zero_row_table(self)
        except Exception:  # noqa: BLE001  # the run's own read raises it, in the node's task
            return self
        if zero_rows is None:
            return self
        keys = keys_of_rows(zero_rows, self.keys())
        tag_keys, data_keys = keys
        table = _without_columns(row_built_columns(zero_rows, keys), unread)
        return StaticOutputOperatorPod._as_upstream_stream(  # pyright: ignore[reportPrivateUsage]  # this node's output, as F builds it
            table,
            tag_keys,
            data_tag_names(tag_keys, [c for c in data_keys if c not in unread]),
            self,
        )

    def _unread_columns(self, read_columns: Collection[str]) -> frozenset[str]:
        """The data columns of this node (not tags) that ``read_columns`` leaves out."""
        tag_keys, data_keys = self.keys()
        wanted = set(read_columns)
        return frozenset(
            c for c in data_keys if c not in wanted and c not in set(tag_keys)
        )

    def _reads_its_own_way(self) -> bool:
        """Whether this node's bound source reads its rows with its own
        ``async_iter_data`` (not the default whole read of ``StreamBase``)."""
        from orcapod.core.streams.base import StreamBase

        source = self._bound_stream()
        return (
            source is not None
            and type(source).async_iter_data is not StreamBase.async_iter_data
        )

    def _snapshot_batch_streams(self) -> Iterator[StreamProtocol] | None:
        """This node's whole rows as per-batch streams of a pinned snapshot, or
        ``None``: the node is read whole (``open_channel``).

        ``None`` here: a node that carries no data of its own is read whole. A bound
        job node gives its source's ``snapshot_batch_streams``, where a projected read
        could be made of it (``_projection_snapshot``).
        """
        return None

    def _transport_table(
        self, stream: StreamProtocol, unread: frozenset[str]
    ) -> pa.Table:
        """One batch's rows (a stream of this node's source) as this node's output
        sends them: the row-built form, without ``unread`` data columns.

        As ``_whole_output`` builds the whole output, per batch (``row_built_columns``
        gives the same result on a whole table and on each slice of it): the batch's
        table in the row-built form when its system tags are what its rows give and F
        is available; otherwise the batch's rows, built as main builds rows.

        Args:
            stream: A batch of this node's rows, a stream of the bound source.
            unread: The data columns the node's successors do not read.

        Returns:
            The table to send.
        """
        from orcapod.core.operators.static_output_pod import (
            RowBuiltFormUnavailable,
            StaticOutputOperatorPod,
        )

        table = stream.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
        built: pa.Table | None = None
        if system_tags_as_rows_give(table):
            try:
                built = StaticOutputOperatorPod._row_built_form(  # pyright: ignore[reportPrivateUsage]  # F, as the whole read
                    table, keys_of_rows(table, stream.keys())
                )
            except RowBuiltFormUnavailable:
                built = None
        if built is None:
            rows = list(stream.iter_data())
            if not rows:
                return table.slice(0, 0)
            built, _, _ = StaticOutputOperatorPod._rows_to_table(  # pyright: ignore[reportPrivateUsage]  # main's row-built table
                rows, keep_token_fields=True
            )
        return _without_columns(built, unread)

    async def async_execute_batches(
        self,
        output: RecordBatchOutput,
        *,
        observer: ExecutionObserverProtocol | None = None,
        read_columns: Collection[str] | None = None,
        keep_whole: bool = True,
        snapshot_streams: Iterator[StreamProtocol] | None = None,
    ) -> StreamProtocol | None:
        """Send this node's rows into ``output`` as Arrow record batches, as they are
        read (ITL-1347, stage 5a).

        The record-batch form of ``async_execute``, for a node whose source reads a
        fixed snapshot. The observer hooks are where ``async_execute`` calls them: the
        start when the node starts, the end after the last batch is sent.

        Where the record batches come from:

        - with ``read_columns`` and a narrowed description (``batch_description``):
          the narrowed read's batches (``_projected_batches``, ITL-1798) when the
          source can make one; otherwise the whole read's, each narrowed;
        - a source that reads a pinned snapshot in batches
          (``SourceProtocol.snapshot_batch_streams``): one record batch per stream,
          read off the event loop on one owner thread, which closes the scan when the
          sending stops, fails or is cancelled, after a read in progress has ended;
        - any other source: this node's ``execute()`` output (``open_channel``), read
          whole at the first read and sent in batches of ``SOURCE_BATCH_ROWS`` rows.

        A failure or cancellation fails ``output`` (its readers raise
        ``UpstreamFailedError``, never a normal end) and is raised.

        Args:
            output: The node's output channel; its stream is ``batch_description``'s.
            observer: Optional execution observer.
            read_columns: The data columns every successor reads (as for
                ``async_execute``).
            keep_whole: Whether to return the node's whole output when the batches
                sent are narrowed. Without it (a run that collects no result) the
                whole batches of a narrowed whole read are not kept, and nothing is
                returned for them.
            snapshot_streams: The snapshot batch streams the node was admitted to
                the region with (``region_snapshot_batches``), sent in place of
                asking the source again; closed unread when a projected read is
                sent instead. ``None``: asked here.

        Returns:
            The node's whole output when the batches sent are a narrowed read's
            (``whole_on_read``, as ``execute`` gives it, or the whole batches read
            as a stream, kept only with ``keep_whole``), else
            ``None``: the output channel's result is the node's output.

        Raises:
            UnboundSourceError: When no concrete data is available.
        """
        try:
            self._refuse_if_job_marked("run")
        except BaseException as error:
            # The unsent snapshot streams close and the output fails, so no reader
            # waits on a refused run (ITL-2210).
            await clean_up_after_refusal(
                error,
                lambda: _close_unsent(snapshot_streams),
                lambda failed=error: output.fail(failed),
            )
            raise
        from orcapod.core.operators.static_output_pod import (
            BatchStreams,
            rows_on_read,
            whole_on_read,
        )
        from orcapod.core.output_bindings import capture_output_bindings

        node_label = self.label
        whole: StreamProtocol | None = None
        try:
            node_hash = graph_hash(self).to_string()
            if observer is not None:
                observer.on_node_start(node_label, node_hash)
            description = output.stream
            unread = (
                self._unread_columns(description.keys()[1])
                if description is not self
                else frozenset()
            )
            sent_whole = False
            if unread and read_columns is not None:
                bindings = capture_output_bindings(self)
                projected = await asyncio.to_thread(
                    self._projected_batches, read_columns, bindings
                )
                if projected is not None:
                    streams, whole_read = projected
                    sent = await _send_record_batches(
                        streams, output, lambda s: self._transport_table(s, unread)
                    )
                    if sent:
                        # The whole read's own stream, its rows read when first read,
                        # as ``execute`` gives it (``whole_on_read``).
                        whole = whole_on_read(self, whole_read(sent), bindings=bindings)
                    else:
                        # No row: the node's own zero-row output, every column of it,
                        # as main collected a node that sent no row.
                        whole = rows_on_read([], self, bindings=bindings)
                    sent_whole = True
            if not sent_whole:
                # The whole batches, kept only when they are not what is sent: a
                # narrowed description over a whole read (a source that cannot make
                # the narrowed read), whose output is the whole batches.
                kept: list[pa.RecordBatch] | None = (
                    [] if unread and keep_whole else None
                )
                # The whole batches' stream takes the bindings as they are before the
                # first read, as main collected a node's rows under the bindings the
                # run started with: a rebind during the read makes it stale.
                whole_streams = BatchStreams(self) if kept is not None else None
                if whole_streams is not None:
                    whole_streams.read_description()
                streams = (
                    snapshot_streams
                    if snapshot_streams is not None
                    else self._snapshot_batch_streams()
                )
                snapshot_streams = None
                if streams is None and self._reads_its_own_way():
                    # Admitted for its batches (``region_snapshot_batches``): a whole
                    # read would bypass the source's own reader.
                    raise RuntimeError(
                        f"The source of {node_label!r} gave no snapshot batches in a "
                        + "job's async run, and it reads its rows its own way "
                        + "(async_iter_data): it is not read whole in its place."
                    )
                if streams is not None:
                    _ = await _send_record_batches(
                        streams,
                        output,
                        lambda s: self._transport_table(s, frozenset()),
                        unread=unread,
                        kept=kept,
                    )
                else:
                    async for batch in self.open_channel():
                        if kept is not None:
                            kept.append(batch)
                        narrowed = _without_columns(
                            pa.Table.from_batches([batch]), unread
                        )
                        for piece in narrowed.to_batches():
                            await output.send(piece)
                if whole_streams is not None and kept is not None:
                    whole = whole_streams(kept)
            # Streams the node was admitted with and did not send (a projected read
            # was sent): an unstarted scan, closed before the end hook, so a failure
            # to close fails the output like any other.
            unsent, snapshot_streams = snapshot_streams, None
            _close_unsent(unsent)
            if observer is not None:
                observer.on_node_end(node_label, node_hash)
        except BaseException as error:
            if snapshot_streams is not None:
                try:
                    _close_unsent(snapshot_streams)
                except Exception as cleanup:  # noqa: BLE001  # the node's own failure is raised
                    error.add_note(
                        "Closing the unsent snapshot batch streams also failed: "
                        + f"{type(cleanup).__name__}: {cleanup}"
                    )
            output.fail(error)
            raise
        await output.close()
        return whole

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(name={self._name!r}, "
            f"tag_schema={dict(self._tag_schema)!r}, "
            f"data_schema={dict(self._data_schema)!r})"
        )

    def _declared_zero_row_table(self) -> "pa.Table | None":
        """A slot's zero-row table, typed by the slot's own Arrow schemas.

        A slot made from a stream, or rebuilt from a saved job, holds the Arrow types
        of its columns (ITL-640): its rows will have them, since a bind accepts only a
        source of those types. A slot declared with Python types only, or one with a
        column whose class is not registered, answers ``None`` (the declared Python
        schema stands in, ITL-1089).
        """
        if not self._resolve() or self._given_arrow_schemas is None:
            return None
        tag_schema, data_schema = self.output_schema(columns=ZERO_ROW_INPUT_COLUMNS)
        own = {field.name: field for schema in self.arrow_schemas for field in schema}
        fields = []
        for name, python_type in {**tag_schema, **data_schema}.items():
            if name in own:
                fields.append(own[name])
            else:
                fields.append(
                    declared_arrow_schema(
                        {name: python_type}, self.data_context.type_converter
                    ).field(name)
                )
        return pa.Table.from_batches([], schema=pa.schema(fields))


def slot_name_for(stream: StreamProtocol, content: ContentHash | None = None) -> str:
    """Return the current implicit slot name of a stream.

    Job-backed derived sources can use their origin's label. Other root sources
    use their source name. Remaining streams use their label and graph digest.
    """
    from orcapod.core.sources.base import RootSource
    from orcapod.core.sources.derived_source import DerivedSource

    if (
        isinstance(stream, DerivedSource)
        and (name := stream.default_slot_name) is not None
    ):
        return name
    if isinstance(stream, RootSource):
        return stream.source_name
    if content is None:
        content = graph_hash(stream)
    return f"{stream.label}:{content.to_hex()}"


class SourceNode(SourceNodeBase):
    """Schema-only input-slot declaration for ``Pipeline`` recording.

    Replaces ``SourceSpec`` as the user-facing way to declare typed pipeline
    inputs.  Pass a ``SourceNode`` inside a ``with pipeline:`` block as the
    upstream for any pod invocation.

    Example::

        slot = SourceNode(name="data", tag_schema={"id": int}, data_schema={"v": float})
        with pipeline:
            result = my_pod(slot)

        job = PipelineJob.from_pipeline(pipeline, database=db, sources={"data": my_source})
        job.run()

    Hash-stability note:
        ``identity_structure()`` returns ``("SourceSpec", name, tag_schema, data_schema)``
        — identical to the old ``SourceSpec`` — so existing DB paths remain valid.
    """

    def _typed_zero_row_table(self) -> "pa.Table | None":
        """The slot's zero-row table from its own Arrow schemas (ITL-640).

        A slot made from a stream or rebuilt from a saved job types its zero-row table
        from the Arrow types it holds, so the nodes over it type theirs too (a saved
        job writes those types); a slot declared with Python types only answers
        ``None``. See ``_declared_zero_row_table``.
        """
        return self._declared_zero_row_table()

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Raise ``UnboundSourceError`` — ``SourceNode`` carries no data.

        Raises:
            UnboundSourceError: Always.
        """
        raise UnboundSourceError(
            f"SourceNode '{self._name}' is not bound to a concrete source. "
            "Use PipelineJob.from_pipeline(..., sources={'<name>': source}) "
            "or job.bind(sources={'<name>': source}) to attach data."
        )

    @classmethod
    def from_stream(
        cls,
        stream: StreamProtocol,
        name: str | None = None,
    ) -> SourceNode:
        """Wrap *stream* in a ``SourceNode``, or return it unchanged if already one.

        Derives tag and data schemas from ``stream.output_schema()``.  The slot
        name is resolved in priority order:

        1. *name* parameter (explicit override — highest priority).
        2. The originating node's label for a job-backed derived source without
           an explicit source ID.
        3. ``stream.source_name`` for other root sources.
        4. The stream's label with a graph hash suffix for other streams.

        Args:
            stream: The upstream stream to wrap.
            name: Optional explicit slot name.

        Returns:
            The original *stream* if it is already a ``SourceNode``; otherwise
            a new ``SourceNode`` with schemas derived from *stream*.
        """
        if isinstance(stream, SourceNode):
            return stream
        tag_schema, data_schema = stream.output_schema()
        slot_name = name if name is not None else slot_name_for(stream)
        if not isinstance(stream, SourceNodeBase):
            _require_stream_arrow_types(stream, slot_name)
        node = cls(
            name=slot_name,
            tag_schema=tag_schema,
            data_schema=data_schema,
            arrow_schemas=(
                stream._given_arrow_schemas  # pyright: ignore[reportPrivateUsage]  # one slot copied into another
                if isinstance(stream, SourceNodeBase)
                else typed_arrow_schemas(stream)
            ),
            _inherited_types=True,
        )
        if isinstance(stream, SourceNodeBase):
            # A loaded job's slot keeps all its saved state (ITL-1138, ITL-640),
            # through the one method every copy of a slot uses.
            node._take_saved_state_of(stream)
        else:
            # The stream a slot was declared from, named or not: a pipeline refuses
            # to capture it directly as well (ITL-1848). Only weakly held.
            try:
                node._declared_from = weakref.ref(stream)
            except TypeError:
                pass
        return node

    # The stream a slot declared with ``from_stream`` was declared from (ITL-1848).
    _declared_from: weakref.ReferenceType[StreamProtocol] | None = None
    # Whether a pipeline's compile built this slot over a source it captured
    # directly, rather than a user declaring it (ITL-1848).
    _built_by_compile: bool = False


_SourceBinding = tuple["StreamProtocol | None", "_DeclaredForm | None"]
_prospective_bindings: ContextVar[Mapping[int, _SourceBinding] | None] = ContextVar(
    "_prospective_bindings", default=None
)


@contextlib.contextmanager
def prospective_source_bindings(
    bindings: Sequence[
        tuple[SourceJobNode, StreamProtocol | None, _DeclaredForm | None]
    ],
) -> Iterator[None]:
    """Expose candidate bindings to schema and identity checks in the current context."""
    if not bindings:
        yield
        return
    token = _prospective_bindings.set(
        {id(slot): (source, form) for slot, source, form in bindings}
    )
    try:
        with (
            isolated_schema_predictions(),
            isolated_identity_chains(),
            isolated_identity_hashes(),
        ):
            yield
    finally:
        _prospective_bindings.reset(token)


class SourceJobNode(RefusesWhenJobMarked, ProvenanceMethods, SourceNodeBase):
    """Execution-ready source node wrapping an optional concrete stream.

    Used inside ``PipelineJob._persistent_node_map``.  The ``_concrete``
    field is **mutable** — ``PipelineJob.bind(sources={...})`` updates it
    in-place so that downstream ``FunctionJobNode`` objects (which hold a
    reference to this same object) automatically see the new concrete source
    without cascading reference updates.

    Hash behaviour:

    * ``content_hash()`` — delegates to the bound source's
      ``identity_structure()`` when bound (via ``identity_structure()``
      override); falls back to schema-based identity when unbound.
    * ``pipeline_hash()`` — always schema-based (inherited); never
      data-inclusive.  This invariant keeps DB paths stable across different
      data sources bound to the same slot.

    Args:
        name: Slot name.
        tag_schema: Tag schema.  Optional when *bound_source* is provided;
            inferred from ``bound_source.output_schema()`` when omitted.
            Stored for future rebind validation.
        data_schema: Data schema.  Optional when *bound_source* is provided;
            inferred from ``bound_source.output_schema()`` when omitted.
            Stored for future rebind validation.
        bound_source: Optional concrete stream.  Can be set or replaced later
            via ``job_node.bound_source = source``.
        data_context: Optional data context override.

    Raises:
        SourceSpecMismatchError: If *bound_source* does not fit the slot or depends
            on a bindable source slot (ITL-1559).
        ValueError: If both *tag_schema* and *data_schema* are omitted and
            *bound_source* is ``None``.
    """

    def __init__(
        self,
        name: str,
        tag_schema: Schema | None = None,
        data_schema: Schema | None = None,
        bound_source: StreamProtocol | None = None,
        data_context: str | contexts.DataContext | None = None,
        arrow_schemas: "tuple[pa.Schema, pa.Schema] | None" = None,
        *,
        _inherited_types: bool = False,
    ) -> None:
        from orcapod.pipeline.source_consistency import (
            binding_dependency_error,
            independent_source_dependency,
        )

        if (dependency := independent_source_dependency(bound_source)) is not None:
            raise binding_dependency_error(dependency, name)
        if tag_schema is None or data_schema is None:
            if bound_source is None:
                raise ValueError(
                    "SourceJobNode requires either explicit tag_schema/data_schema "
                    "or a bound_source to derive schemas from."
                )
            declared_schema = tag_schema if tag_schema is not None else data_schema
            if declared_schema is not None and not _inherited_types:
                converter = contexts.resolve_context(data_context).type_converter
                require_python_schema_without_narrow_float_keys(
                    declared_schema, converter
                )
            derived_tag, derived_data = bound_source.output_schema()
            if arrow_schemas is None:
                # Each role's Arrow schema from where that role comes from: an omitted
                # role takes the source's, a declared one its declaration's (one Arrow
                # type per Python type), so a declared role is never replaced by the
                # source's types (CodeRabbit on PR 454).
                source_tag, source_data = typed_arrow_schemas(bound_source)
                converter = contexts.resolve_context(data_context).type_converter
                arrow_schemas = (
                    source_tag
                    if tag_schema is None
                    else declared_arrow_schema(tag_schema, converter),
                    source_data
                    if data_schema is None
                    else declared_arrow_schema(data_schema, converter),
                )
            if tag_schema is None:
                tag_schema = derived_tag
            if data_schema is None:
                data_schema = derived_data
            _inherited_types = True
        super().__init__(
            name=name,
            tag_schema=tag_schema,
            data_schema=data_schema,
            data_context=data_context,
            arrow_schemas=arrow_schemas,
            _inherited_types=_inherited_types,
        )
        self._bound_source: StreamProtocol | None = None
        self._binding_generation = 0
        self._declared_form: _DeclaredForm | None = None
        self._binding_owner: weakref.ReferenceType[PipelineJob] | None = None
        # The job and operation that released this slot, while that operation's
        # mark may still stand (``_owning_job``, ITL-2210).
        self._retired_from: (
            tuple[weakref.ReferenceType[PipelineJob], JobMark, int] | None
        ) = None
        # The mark of the job that owns this slot, kept with it: the slot refuses
        # while that mark stands, also once the job is gone (ITL-2210).
        self._owner_mark: JobMark | None = None
        self._slot_display_position: int | None = None
        # A read-only view's unbound slot keeps what its saved job-backed binding
        # records, so its stored results save the same dependencies (ITL-2072).
        self._saved_binding_dependencies: tuple[StoredBindingDependency, ...] = ()
        if bound_source is not None:
            # Checks the source and, for a narrower one, records how its rows become
            # rows of the declared schema (ITL-1112), as the setter does, but does not
            # stamp the slot as modified (ITL-1095). super().__init__() has
            # initialised the hash caches it invalidates.
            self._bind(bound_source)

    # ------------------------------------------------------------------
    # bound_source property — explicit binding with cache invalidation
    # ------------------------------------------------------------------

    def run(self, *, load_only: bool = False) -> StreamView:
        """Read the bound source's rows and return a ``StreamView`` of all of them.

        As every job node's ``run()``, it first checks the bound source for new data
        (``check_sources``, ITL-1102): a check that raises warns
        (``SourceCheckFailedWarning``) and the source's held rows are read. A source is
        read, never computed, so ``load_only`` changes nothing, except that a load-only
        run refuses a bound stream that computes or delivers when read (ITL-1121); a job
        node's ``run()`` takes it (ITL-1095).

        Args:
            load_only: Accepted for every job node; a source reads its rows either way.

        Raises:
            InconsistentSourceError: If the bound stream reads conflicting sources.
            SourceSpecMismatchError: If the bound stream now depends on a source slot
                or its live inputs contain a cycle (ITL-1559).
            UnboundSourceError: When no concrete source is bound.
            ValueError: If ``load_only`` and the bound stream computes or delivers
                when read (``node_run.refuse_unloadable_inputs``).
        """
        self._refuse_if_job_marked("run")
        from orcapod.pipeline.node_run import (
            check_sources,
            database_write_scope,
            refuse_interrupted_job_install,
            refuse_unloadable_inputs,
        )
        from orcapod.pipeline.source_consistency import (
            require_consistent_sources,
            require_live_source_bindings,
        )

        # A job an interrupted operation marked refuses first (ITL-2210).
        refuse_interrupted_job_install(self)
        require_live_source_bindings([self])
        require_consistent_sources([(f"node {self.label!r}", self)])
        # A cached source writes its cache when checked or read: its store's writer
        # scope is held for the run.
        with database_write_scope([self], load_only=load_only):
            _ = check_sources([self])
            if load_only:
                refuse_unloadable_inputs(self)
            return super().run()

    @property
    def bound_source(self) -> StreamProtocol | None:
        """The concrete stream currently bound to this slot, or ``None``."""
        return self._bound_source

    def _has_binding(self) -> bool:
        """Whether a concrete source is bound to this slot."""
        return self._bound_source is not None

    @bound_source.setter
    def bound_source(self, value: StreamProtocol | None) -> None:
        """Bind *value* as the concrete source and invalidate both hash caches.

        A source must fit the slot's declared schema before the binding changes.
        A narrower source (``x: int`` for a slot declaring ``x: int | None``) is
        accepted, and the node gives its rows as rows of the declared schema
        (ITL-1112). ``None`` unbinds.
        In a job, assignment uses the binding checks of ``PipelineJob.bind()``.
        Binding stamps the slot as modified, so every job node fed by it is stale and
        reads empty until it runs again (ITL-1095).

        Raises:
            InconsistentSourceError: If the replacement introduces conflicting sources.
            SourceSpecMismatchError: If *value* does not fit the declared schema or
                depends on a bindable source slot or on this job's own node (ITL-1559).
            RuntimeError: If an operation that changes the slot's job was
                interrupted (ITL-2210), a compile that replaced this slot among them
                (ITL-2206).
        """
        self._refuse_if_job_marked("change a slot binding of")
        from orcapod.pipeline.source_consistency import (
            require_live_source_bindings,
        )

        owner = self._get_binding_owner()
        if owner is None:
            require_live_source_bindings((self,), rebinding=((self, value),))
            self._bind(value)
            self._update_modified_time()
        else:
            owner._replace_source_binding(self, value)  # pyright: ignore[reportPrivateUsage]  # the setter uses the job's binding transaction

    @property
    def binding_generation(self) -> int:
        """In-memory revision of this slot's binding, independent of identity."""
        return self._binding_generation

    def _set_binding_owner(self, owner: PipelineJob | None) -> None:
        """Route changes to a job while this is one of its active slots."""
        self._binding_owner = weakref.ref(owner) if owner is not None else None
        self._owner_mark = owner._mark if owner is not None else None  # pyright: ignore[reportPrivateUsage]  # the job's one mark
        self._retired_from = None

    def _owning_job(self) -> MarkableJobProtocol | None:
        """What refuses this slot's uses: its job, the mark that retired it, or ``None``.

        The job it belongs to; or, for a slot an operation of a job replaced, that
        job while the mark of that operation stands, or the mark itself once the
        job is gone, so the slot still refuses (ITL-2210).
        """
        owner = self._get_binding_owner()
        if owner is not None:
            return owner
        if self._retired_from is not None:
            job_ref, mark, episode = self._retired_from
            if not mark.stands(episode):
                return None
            job = job_ref()
            return job if job is not None else mark
        if self._owner_mark is not None and self._owner_mark.stands():
            return self._owner_mark  # the owning job is gone, marked
        return None

    def _retire_from(self, job: PipelineJob, mark: JobMark) -> None:
        """Release this slot from ``job``, whose operation of ``mark`` replaced it.

        The slot belongs to no job afterwards; it keeps the job's refusals while
        that operation's mark stands, holding the mark, not the job (ITL-2210).

        Args:
            job: The job releasing the slot.
            mark: The job's mark, while the replacing operation runs.
        """
        self._retired_from = (weakref.ref(job), mark, mark.episode)
        self._binding_owner = None
        self._owner_mark = None

    def _get_binding_owner(self) -> PipelineJob | None:
        """Return the job that owns this active slot, if any."""
        return self._binding_owner() if self._binding_owner is not None else None

    def _bound_stream(self) -> StreamProtocol | None:
        """Resolve the live binding before reading it, even if its rows are cached.

        A slot of a job an interruption marked refuses before it says it is
        unbound: binding it again is refused too (ITL-2210).
        """
        from orcapod.pipeline.source_consistency import (
            refuse_use_of_interrupted_job,
            require_live_source_bindings,
        )

        refuse_use_of_interrupted_job(self, "read a node of")
        if self._bound_source is not None:
            require_live_source_bindings((self,))
        return self._bound_source

    def _inspected_binding(self) -> StreamProtocol | None:
        """Check the live binding as an inspection does and return it (ITL-2210).

        The walk reads the declared structure of a marked job instead of refusing
        it (``require_live_source_bindings(..., inspecting=True)``); every public
        member reached otherwise refuses as anywhere.
        """
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        if self._bound_source is not None:
            require_live_source_bindings((self,), inspecting=True)
        return self._bound_source

    def _schema_binding(self) -> _SourceBinding:
        """Use the candidate for schema checks during storage validation."""
        bindings = _prospective_bindings.get()
        if bindings is not None and (binding := bindings.get(id(self))) is not None:
            return binding
        return self._inspected_binding(), self._declared_form

    def _bind(self, value: StreamProtocol | None) -> None:
        """Check and install a binding once its independence from slots is checked.

        The binding the setter and ``__init__`` share. Only the setter stamps the slot
        as modified (ITL-1095): a node built with its source is not a rebinding.

        Raises:
            InconsistentSourceError: If the bound stream reads conflicting sources.
            SourceSpecMismatchError: If *value* does not fit the declared schema.
        """
        from orcapod.pipeline.source_consistency import require_consistent_sources

        form = None
        if value is not None:
            require_consistent_sources([(f"slot {self.name!r}", value)])
            form = self._declared_form_for(value)
        self._apply_binding(value, form)

    def _apply_binding(
        self, value: StreamProtocol | None, form: _DeclaredForm | None
    ) -> None:
        """Install a validated binding and invalidate its cached hashes."""
        from orcapod.core.sources.derived_source import DerivedSource

        with self._identity_lock:
            self._invalidate_identity_chains()
            self._bound_source = value
            if value is not None:
                self._job_backed_binding = (
                    isinstance(value, DerivedSource)
                    and value.live_source_inputs is None
                )
                if isinstance(value, RootSource):
                    self._default_source_name |= (
                        not value._source_name_given  # pyright: ignore[reportPrivateUsage]  # report default slot names without disclosing locations
                        and value._source_name == self.name  # pyright: ignore[reportPrivateUsage]  # inspect the assigned name without resolving identity
                    )
            self._binding_generation += 1
            self._declared_form = form
            self._invalidate_content_hash_cache()
            self._invalidate_pipeline_hash_cache()

    @property
    def last_modified(self) -> datetime | None:
        """When the slot's content last changed: its binding or its bound source.

        The later of the time the slot was bound and the bound source's own
        ``last_modified`` (a ``CachedSource`` or ``PollingSource`` moves it when it
        reads new rows). A bound source that does not know its modification time makes
        the slot's unknown too (``None``), so every node below it is stale. Every run
        first checks the bound source for new data (``check_for_new_data``, ITL-1102),
        which moves its modified time when it found some. A source that cannot see its
        data change (one built over data held in memory) is not re-read: build a new
        source object and bind it, or clear the dependent nodes.
        """
        own = self._modified_time
        source = self._inspected_binding()
        if source is None:
            return own
        bound = source.last_modified
        if bound is None or own is None:
            return bound
        return max(own, bound)

    def _declared_form_for(self, source: StreamProtocol) -> _DeclaredForm | None:
        """Check *source* and return how its rows become rows of the declared schema.

        Args:
            source: The stream being bound.

        Returns:
            ``None`` when the source's rows already are rows of the declared schema
            (the same type objects, column order and system-tag names and order), so
            they pass unchanged;
            otherwise the ``_DeclaredForm`` that makes them so.

        Raises:
            SourceSpecMismatchError: If *source* does not fit the declared schema.
        """
        source_tag, source_data, narrower = self._fit(source)
        # _fit has checked that the source has exactly one pair and nothing else.
        source_ids, record_ids, _ = _system_tag_columns(source, source_tag.keys())
        declared_source_id, declared_record_id = system_tag_column_names(
            self._schema_hash_str
        )
        renames = {
            name: declared
            for name, declared in (
                (source_ids[0], declared_source_id),
                (record_ids[0], declared_record_id),
            )
            if name != declared
        }
        tag_order = tuple(self._tag_schema.keys())
        data_order = tuple(self._data_schema.keys())
        source_system_tags = [
            name
            for name in source.keys(columns={"system_tags": True})[0]
            if name not in source_tag
        ]
        # Exactly the declared types: a structural class of the declared identity is
        # another class object, and the slot shows the declared one.
        if (
            dict(source_tag) == dict(self._tag_schema)
            and dict(source_data) == dict(self._data_schema)
            and not renames
            and tuple(source_tag.keys()) == tag_order
            and tuple(source_data.keys()) == data_order
            and source_system_tags == [declared_source_id, declared_record_id]
        ):
            return None
        return _DeclaredForm(
            nullable=narrower,
            renames=renames,
            tag_order=tag_order,
            data_order=data_order,
            system_tag_order=(declared_source_id, declared_record_id),
        )

    def _declared_rows(
        self, rows: Iterator[tuple[TagProtocol, DataProtocol]], form: _DeclaredForm
    ) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Yield each row of a narrower source as a row of the declared schema.

        Closing this iterator closes *rows*, so the source's cleanup runs.
        """
        try:
            for tag, data in rows:
                yield self._declared_row(tag, data, form)
        finally:
            _close(rows)

    @staticmethod
    def _declared_row(
        tag: TagProtocol, data: DataProtocol, form: _DeclaredForm
    ) -> tuple[TagProtocol, DataProtocol]:
        """Return one row of a narrower source as a row of the declared schema.

        The row's tag (with its system tags) and data (with its source info) Arrow
        tables go through ``form``, and the row is rebuilt from them with its own
        data context.
        """
        tag_table = form.apply(tag.as_table(columns={"system_tags": True}))
        data_table = form.apply(data.as_table(columns={"source": True, "meta": True}))
        new_tag = (
            Tag(tag_table, data_context=tag.data_context_key)
            if tag_table.num_columns
            else tag
        )
        return new_tag, Data(data_table, data_context=data.data_context_key)

    def _declared_stream(
        self, source: StreamProtocol, form: _DeclaredForm, table: pa.Table
    ) -> ArrowTableStream:
        """Return a stream over *table*, read from *source*, as the declared schema.

        *table* must hold the system-tag, source-info and context columns, so the
        stream selects, sorts and hashes the declared rows as any stream does.
        """
        return ArrowTableStream._from_derived_table(
            form.apply(table),
            tag_columns=tuple(self._tag_schema.keys()),
            data_context=source.data_context,  # pyright: ignore[reportAttributeAccessIssue]  # StreamProtocol omits data_context, which every concrete stream provides (ITL-844)
        )

    # ------------------------------------------------------------------
    # Identity — delegate to bound source when set
    # ------------------------------------------------------------------

    def _identity_leaf(
        self, walk: IdentityWalkProtocol
    ) -> tuple[str, ContentHash | None]:
        """Resolve the proposed or live source identity for this slot."""
        if not walk.include_sources:
            return self.name, None
        bindings = _prospective_bindings.get()
        if bindings is not None and (binding := bindings.get(id(self))) is not None:
            return self._binding_identity_leaf(walk, binding[0])
        bound = self._bound_source
        if type(self) is SourceJobNode and isinstance(bound, RootSource):
            cached = self._memoized_polling_content_hash(
                bound, bound.data_context.semantic_hasher
            )
            if cached is not None:
                return self.name, cached
        return super()._identity_leaf(walk)

    def _memoized_polling_content_hash(
        self, bound: RootSource, hasher: SemanticHasherProtocol
    ) -> ContentHash | None:
        """Look in the slot's memo and its transparent polling delegates."""
        from orcapod.core.sources.cached_source import memoized_polling_content_hash

        return memoized_polling_content_hash(
            bound, hasher, self._content_hash_cache.get(hasher.hasher_id)
        )

    def identity_structure(self) -> Any:
        """Use the bound source's equality preimage, or the declaration's if unbound."""
        track_binding_dependency(self)
        source, _ = self._schema_binding()
        if source is not None:
            from orcapod.core.sources.cached_source import wraps_polling_source

            if wraps_polling_source(source):
                # Its identity calls user code: a marked job refuses (ITL-2210).
                self._refuse_if_job_marked("read a node of")
            return source.identity_structure()
        return super().identity_structure()

    def _row_keys(self) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """The tag and data keys of this node's rows, known without reading a row.

        The bound source's rows have the keys of its table (``keys_of_rows``, over its
        typed zero-row table, which reads no row). A narrower bind (``_DeclaredForm``)
        and an unbound slot answer with the slot's own keys: their description reports
        its types undeclared (``arrow_types_declared``).
        """
        source = self._inspected_binding()
        if source is None or self._declared_form is not None:
            return self.keys()
        table = typed_zero_row_input(source)
        if table is None:
            return self.keys()
        return keys_of_rows(table, source.keys())

    def arrow_schema(self) -> pa.Schema:
        """The Arrow schema of the columns this stream passes between job nodes.

        See ``stream_arrow_schema``. A narrower bind hands on its rows as ``main`` gives
        them (``RowsOnRead``), so its description is the declared Python schema's
        (``arrow_types_declared`` is false): no second placement rule.
        """
        if self._declared_form is not None:
            return stream_arrow_schema(self, self.keys(), from_table=False)
        return stream_arrow_schema(self, self._row_keys())

    @property
    def arrow_types_declared(self) -> bool:
        """False for a narrower bind (see ``arrow_schema``), else as every source node."""
        if self._declared_form is not None:
            return False
        return super().arrow_types_declared

    def _rows_table(
        self,
    ) -> tuple[pa.Table, tuple[tuple[str, ...], tuple[str, ...]]] | None:
        """The bound source's table and the keys of its rows (``keys_of_rows``).

        ``None`` for a narrower bind (its rows are given as the declared schema one by
        one, ``_declared_rows``), for a node that is not exactly a ``SourceJobNode``
        (a subclass may read its rows its own way), and for a bound stream that is not
        a library source kind whose table is its rows (``TABLE_IS_ROWS``): the node then
        hands on those rows (``RowsOnRead``).

        Raises:
            UnboundSourceError: When no concrete source is attached.
        """
        if not reads_as_its_class(self, SourceJobNode):
            # A subclass, or a node with a member replaced on the instance, may read
            # its rows its own way (an ``iter_data`` that filters, or rows of its own
            # without a bound source): its rows, as main iterated them (ITL-1347, the
            # one rule).
            return None
        source = self._bound_stream()
        if source is None:
            raise UnboundSourceError(
                f"SourceJobNode '{self._name}' has no concrete source bound. "
                "Call job.bind(sources={'<name>': source}) before running."
            )
        if self._declared_form is not None:
            return None
        if (
            not table_is_rows(source)
            or source.data_context_key != self.data_context_key
        ):
            # Not a library source kind whose table is its rows (a side-effect or
            # function pod stream, an operator's result, a raw stream, a poller), or
            # one whose rows report another data context than the node's: its rows,
            # as main iterated them (the edge table is built in the node's context).
            return None
        with self._stored_source_read():
            table = source.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
        if not system_tags_as_rows_give(table):
            # System tags the rows would type otherwise (a narrow integer, a
            # nullable field): the rows decide, as on main.
            return None
        return table, keys_of_rows(table, source.keys())

    def _projected_read(
        self, read_columns: Collection[str], bindings: OutputBindings
    ) -> tuple[StreamProtocol, WholeRead | None] | None:
        """The bound source read with only ``read_columns`` of its data (ITL-1798).

        Only where the whole read takes the table route (``_rows_table``) and the
        source can scan fewer columns (``SourceProtocol.projected_table``): the
        narrowed table goes through the same F as the whole one. The whole read
        (``WholeRead``) is made when the output's rows are first read; a column
        selection on the output takes the narrowed table in its place. With no row,
        the narrowed read's output is the node's zero-row output, as for the whole
        read, and there is no whole read to make.

        Only over a snapshot of the source at its pinned version
        (``SourceProtocol.pinned_snapshot``): the narrowed rows are read from it now
        and the whole rows, when read, from the same snapshot, so they are always of
        the version the run used, as the whole output held when produced is, also
        after a later check or run pins a newer version on the source. A kind that
        keeps no version is read whole.

        Args:
            read_columns: The data columns the node's successors read.
            bindings: The bindings at production.

        Returns:
            The narrowed read's output and the whole read (``None`` with no row), or
            ``None``: the node is read whole.
        """
        from orcapod.core.operators.static_output_pod import (
            RowBuiltFormUnavailable,
            StaticOutputOperatorPod,
            at_edge,
        )
        from orcapod.core.streams.arrow_table_stream import ArrowTableStream, WholeRead

        found = self._projection_snapshot()
        if found is None:
            return None
        source, snapshot, zero_rows = found
        table = snapshot.projected_table(read_columns, columns=ZERO_ROW_INPUT_COLUMNS)
        if table is None:
            return None
        if not system_tags_as_rows_give(table):
            return None
        source_keys = source.keys()
        names = set(table.column_names)
        narrow_keys = keys_of_rows(
            table,
            (source_keys[0], tuple(c for c in source_keys[1] if c in names)),
        )
        try:
            narrow = StaticOutputOperatorPod._output_stream(  # pyright: ignore[reportPrivateUsage]  # F and the identity, as the whole read
                table, narrow_keys, self, bindings=bindings
            )
        except RowBuiltFormUnavailable:
            return None
        if table.num_rows == 0:
            # The node's zero-row output: what the whole read hands on with no row.
            return narrow, None
        assert isinstance(narrow, ArrowTableStream)

        def whole() -> ArrowTableStream:
            # The whole read, of the snapshot the narrowed rows were read from, as a
            # table (rows the row-built form refuses are built here, as at an edge).
            stream = at_edge(self._whole_output_of(snapshot, bindings))
            assert isinstance(stream, ArrowTableStream)
            return stream

        return narrow, WholeRead(
            whole, narrow, keys_of_rows(zero_rows, source_keys), table.num_rows
        )

    def _projected_batches(
        self, read_columns: Collection[str], bindings: OutputBindings
    ) -> tuple[Iterator[StreamProtocol], Callable[[int], WholeRead]] | None:
        """The bound source read with only ``read_columns``, in batches (ITL-1798).

        The async route's projected read: the snapshot's batches
        (``SourceProtocol.projected_batch_streams``), each the rows the whole read's
        batch gives (``async_iter_data``) without the unread data columns, read as
        they are asked for. The node's whole read (``WholeRead``) is of the same
        snapshot, as for ``_projected_read``; it keeps no narrowed read.

        Args:
            read_columns: The data columns the node's successors read.
            bindings: The bindings at production.

        Returns:
            The batches and the way to the whole read (from the row count sent), or
            ``None``: the node is read whole.
        """
        from orcapod.core.operators.static_output_pod import at_edge
        from orcapod.core.streams.arrow_table_stream import ArrowTableStream, WholeRead

        found = self._projection_snapshot()
        if found is None:
            return None
        source, snapshot, zero_rows = found
        streams = snapshot.projected_batch_streams(read_columns)
        if streams is None:
            return None
        keys = keys_of_rows(zero_rows, source.keys())

        def whole() -> ArrowTableStream:
            # As ``_projected_read``'s: the snapshot read whole, as a table.
            stream = at_edge(self._whole_output_of(snapshot, bindings))
            assert isinstance(stream, ArrowTableStream)
            return stream

        return streams, lambda num_rows: WholeRead(whole, None, keys, num_rows)

    def _key_restricted_snapshot(
        self, columns: Sequence[str], rows: Collection[tuple[object, ...]]
    ) -> tuple[SourceProtocol, SourceProtocol, SourceProtocol, pa.Table] | None:
        """The bound source, its snapshot, the snapshot restricted to ``rows`` of
        ``columns`` and its zero-row table (ITL-2256), or ``None``: read whole.

        Only where a projected read could be made (``_projection_snapshot``: the table
        route, no declared form, the node's data context, a pinned version), and the
        snapshot restricts itself (``SourceProtocol.restricted_to_keys``).
        """
        found = self._projection_snapshot()
        if found is None:
            return None
        source, snapshot, zero_rows = found
        restricted = snapshot.restricted_to_keys(columns, rows)
        if restricted is None:
            return None
        return source, snapshot, restricted, zero_rows

    def execute_restricted_to_keys(
        self,
        columns: Sequence[str],
        rows: Collection[tuple[object, ...]],
        *,
        observer: ExecutionObserverProtocol | None = None,
    ) -> tuple[StreamProtocol, StreamProtocol] | None:
        """Read this node's source restricted to the key tuples ``rows`` (ITL-2256).

        Asked by the sync orchestrator for a source node whose one successor is a join
        (``pipeline.key_demand``), once the join's other input is complete: the join
        gets only the rows whose ``columns`` hold one of ``rows``, the only rows it can
        match. Those rows are this node's rows, unchanged, through the same F as the
        whole read. The node's own output is still its whole read, made from the same
        snapshot when its rows are first read (``whole_on_read``). An execution
        detail: no hash, schema, record id or stored row depends on it.

        Args:
            columns: The key columns, in the order of each tuple's values.
            rows: The key tuples.
            observer: Optional execution observer.

        Returns:
            The stream for the join and the node's own output, or ``None`` (nothing
            read, no observer event): the caller executes the node as before.
        """
        self._refuse_if_job_marked("run")
        from orcapod.core.operators.static_output_pod import (
            RowBuiltFormUnavailable,
            StaticOutputOperatorPod,
            at_edge,
            rows_on_read,
            whole_on_read,
        )
        from orcapod.core.output_bindings import capture_output_bindings
        from orcapod.core.streams.arrow_table_stream import ArrowTableStream, WholeRead

        found = self._key_restricted_snapshot(columns, rows)
        if found is None:
            return None
        source, snapshot, restricted, zero_rows = found
        bindings = capture_output_bindings(self)
        node_label = self.label
        node_hash = graph_hash(self).to_string()
        if observer is not None:
            observer.on_node_start(node_label, node_hash)
        try:
            table = restricted.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
            edge: StreamProtocol | None = None
            if system_tags_as_rows_give(table):
                try:
                    edge = StaticOutputOperatorPod._output_stream(  # pyright: ignore[reportPrivateUsage]  # F and the identity, as the whole read
                        table,
                        keys_of_rows(table, source.keys()),
                        self,
                        bindings=bindings,
                    )
                except RowBuiltFormUnavailable:
                    edge = None
            if edge is None:
                # The rows decide, as the whole read's do (``_whole_output_of``).
                edge = at_edge(
                    rows_on_read(list(restricted.iter_data()), self, bindings=bindings)
                )
        finally:
            _close_copy(restricted)

        def whole() -> ArrowTableStream:
            # The whole read, of the snapshot the restricted rows were read from.
            stream = at_edge(self._whole_output_of(snapshot, bindings))
            assert isinstance(stream, ArrowTableStream)
            return stream

        own = whole_on_read(
            self,
            WholeRead(whole, None, keys_of_rows(zero_rows, source.keys()), None),
            bindings=bindings,
        )
        if observer is not None:
            observer.on_node_end(node_label, node_hash)
        return edge, own

    def restricted_batches(
        self, columns: Sequence[str], rows: Collection[tuple[object, ...]]
    ) -> tuple[Iterator[StreamProtocol], WholeRead] | None:
        """This node's source restricted to the key tuples ``rows``, in batches, and
        the node's whole read (ITL-2256); ``None``: read whole.

        The async route's form of ``execute_restricted_to_keys``: the restricted
        snapshot's batch streams, read as they are asked for, and the node's whole
        read (``WholeRead``) of the same snapshot, made when its rows are first read.
        The restricted copy is closed when the streams end or are closed.

        Args:
            columns: The key columns, in the order of each tuple's values.
            rows: The key tuples.
        """
        self._refuse_if_job_marked("read a node of")
        from orcapod.core.operators.static_output_pod import at_edge
        from orcapod.core.output_bindings import capture_output_bindings
        from orcapod.core.streams.arrow_table_stream import ArrowTableStream, WholeRead

        found = self._key_restricted_snapshot(columns, rows)
        if found is None:
            return None
        source, snapshot, restricted, zero_rows = found
        streams = restricted.snapshot_batch_streams()
        if streams is None:
            _close_copy(restricted)
            return None
        bindings = capture_output_bindings(self)

        def whole() -> ArrowTableStream:
            stream = at_edge(self._whole_output_of(snapshot, bindings))
            assert isinstance(stream, ArrowTableStream)
            return stream

        def closing() -> Generator[StreamProtocol, None, None]:
            try:
                yield from streams
            finally:
                close = getattr(streams, "close", None)
                if close is not None:
                    close()
                _close_copy(restricted)

        return closing(), WholeRead(
            whole, None, keys_of_rows(zero_rows, source.keys()), None
        )

    def region_snapshot_batches(self) -> Iterator[StreamProtocol] | None:
        """The bound source's snapshot batch streams, asked when a job's async run
        decides this node's route (ITL-1347, stage 5a), or ``None``.

        For a source that reads its rows its own way (its own ``async_iter_data``):
        streams admit the node to the batch region, and are what it sends
        (``async_execute_batches``' ``snapshot_streams``); ``None`` keeps it on main's
        row route, outside the region, so it is never read whole in place of its own
        reader. ``None`` both where no projected read could be made of the source
        (``_projection_snapshot``: this class, the table route, no declared form, the
        node's data context, a pinned version) and where its
        ``snapshot_batch_streams`` answers ``None``.
        """
        self._refuse_if_job_marked("read a node of")
        return self._snapshot_batch_streams()

    def _snapshot_batch_streams(self) -> Iterator[StreamProtocol] | None:
        """The bound source's per-batch snapshot streams (ITL-1347, stage 5a), or
        ``None``: read whole.

        Only where a projected read could be made of the source
        (``_projection_snapshot``: the table route, no declared form, the node's data
        context, a pinned version), so the batches are exactly the whole read's rows.
        """
        found = self._projection_snapshot()
        if found is None:
            return None
        _, snapshot, _ = found
        return snapshot.snapshot_batch_streams()

    def _projection_snapshot(
        self,
    ) -> tuple[SourceProtocol, SourceProtocol, pa.Table] | None:
        """The bound source, its snapshot at its pinned version and its zero-row
        table, when a projected read may be made of it; ``None``: read whole.

        Only where the whole read takes the table route (``_rows_table``) and the
        source keeps a version (``SourceProtocol.pinned_snapshot``): both reads, the
        narrowed one now and the whole one when asked, are of the version the run
        uses, whatever a later check pins on the source. A kind that cannot keep a
        version is read whole now, as on main.
        """
        from orcapod.protocols.core_protocols import SourceProtocol

        if not reads_as_its_class(self, SourceJobNode):
            return None
        source = self._bound_stream()
        if (
            source is None
            or self._declared_form is not None
            or not isinstance(source, SourceProtocol)
            or not table_is_rows(source)
            or source.data_context_key != self.data_context_key
        ):
            # As ``_rows_table``: the whole read decides (and raises when unbound).
            return None
        zero_rows = typed_zero_row_table(source)
        if zero_rows is None:
            return None
        snapshot = source.pinned_snapshot()
        if snapshot is None:
            return None
        return source, snapshot, zero_rows

    def _whole_output_of(
        self, snapshot: SourceProtocol, bindings: OutputBindings
    ) -> StreamProtocol:
        """This node's whole output read from ``snapshot`` (a projected output's).

        ``_whole_output`` over the snapshot in place of the bound source: the same
        table route, and the same rows when the row-built form decides, read at the
        snapshot's version. ``_projected_read`` has checked what ``_rows_table``
        checks of the source (class, declared form, kind, data context).

        Args:
            snapshot: The source at the version the narrowed rows were read at.
            bindings: The bindings at production.
        """
        from orcapod.core.operators.static_output_pod import (
            RowBuiltFormUnavailable,
            StaticOutputOperatorPod,
            rows_on_read,
        )

        table = snapshot.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
        if system_tags_as_rows_give(table):
            try:
                return StaticOutputOperatorPod._output_stream(  # pyright: ignore[reportPrivateUsage]  # F and the identity, as the whole read
                    table, keys_of_rows(table, snapshot.keys()), self, bindings=bindings
                )
            except RowBuiltFormUnavailable:
                pass
        # The rows decide, as on main.
        return rows_on_read(snapshot.iter_data(), self, bindings=bindings)

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Delegate to concrete source, or raise if unbound.

        Raises:
            UnboundSourceError: When no concrete source is attached.
        """
        self._refuse_if_job_marked("read a node of")
        source = self._bound_stream()
        if source is None:
            raise UnboundSourceError(
                f"SourceJobNode '{self._name}' has no concrete source bound. "
                "Call job.bind(sources={'<name>': source}) before running."
            )
        with self._stored_source_read():
            rows = self._rows_read_in_slot(iter(source.iter_data()))
        if self._declared_form is None:
            return rows
        return self._declared_rows(rows, self._declared_form)

    def _rows_read_in_slot(
        self, rows: Iterator[tuple[TagProtocol, DataProtocol]]
    ) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Advance a lazy source in this slot's read context, one row at a time.

        A source may only create its generator when asked for rows (a function pod's
        stream over a restored source); its reads happen at each advance. The
        context is entered for each advance only, so it never leaks to the caller
        between rows. Closing this iterator closes *rows* (in the slot's context),
        so a source that keeps its iterator still runs its cleanup.

        Its first advance checks the job again: an iterator taken before an
        interruption marked the job refuses then, and reads nothing (ITL-2210).
        """
        try:
            self._refuse_if_job_marked("read a node of")
            while True:
                with self._stored_source_read():
                    try:
                        row = next(rows)
                    except StopIteration:
                        return
                yield row
        finally:
            with self._stored_source_read():
                _close(rows)

    @contextlib.contextmanager
    def _stored_source_read(self) -> Iterator[None]:
        """Name this slot in a restored source's read diagnostics."""
        from orcapod.contexts.stored import reading_source_slot
        from orcapod.pipeline.stored_source import StoredSourceUnavailableError

        try:
            with reading_source_slot(self.name):
                yield
        except StoredSourceUnavailableError as exc:
            exc.add_note(f"Reading stored results for source slot {self.name!r}.")
            raise

    def _typed_zero_row_table(self) -> "pa.Table | None":
        """The bound source's zero-row table in the declared form; ``None`` if unknown.

        A source given in the declared form (``_DeclaredForm``) has its zero-row table
        given in that form too, so it has exactly the schema of the node's populated
        table (ITL-1112, ITL-912). ``None`` when unbound or when the source cannot type
        its rows without rows. See ``typed_zero_row_table``.
        """
        source, form = self._schema_binding()
        if source is None:
            return self._declared_zero_row_table()
        table = typed_zero_row_table(source)
        if table is None or form is None:
            return table
        return form.apply(table)

    def _display_name(self) -> str:
        """The name a preview header shows: the bound source's assigned label, else the
        node's own. The node's label and the slot's name are not changed (ITL-1454)."""
        from orcapod.core.sources.display_names import labelled_source

        source = labelled_source(self._bound_source)
        if source is None or self.has_assigned_label:
            return self.label
        return source.label

    def _schema_requires_io(self, config: ColumnConfig) -> bool:
        """Whether reading the schema with ``config`` would poll: as for the bound source."""
        source, _ = self._schema_binding()
        return source is not None and schema_requires_io(source, config)

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the bound source's head, or no rows when no source is bound.

        A narrower bound source's rows are shown as rows of the declared schema.
        """
        self._refuse_if_job_marked("read a node of")
        source = self._bound_stream()
        if source is None:
            check_head_size(n)
            return self._head_without_rows(
                ColumnConfig.handle_config(columns, all_info=all_info),
                ViewStatus.UNAVAILABLE,
                note="no source bound",
            )
        if self._declared_form is None:
            with self._stored_source_read():
                return head_of(source.head(n, columns=columns, all_info=all_info), self)
        # The source's own head, read with every column group the declared stream
        # needs; the declared stream then selects the asked-for groups and computes
        # the content hashes of the declared rows. Nothing is computed.
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        with self._stored_source_read():
            view = head_of(
                source.head(
                    n,
                    columns=ColumnConfig(
                        meta=True,
                        source=True,
                        system_tags=True,
                        context=True,
                        sort_by_tags=config.sort_by_tags,
                    ),
                ),
                self,
            )
        table = self._declared_stream(source, self._declared_form, view.table).as_table(
            columns=config
        )
        renames = self._declared_form.renames
        tag_columns = {renames.get(c, c) for c in view.tag_columns}
        return dataclasses.replace(
            view,
            table=table,
            tag_columns=tuple(c for c in table.column_names if c in tag_columns),
        )

    async def async_iter_data(
        self,
    ) -> AsyncIterator[tuple[TagProtocol, DataProtocol]]:
        """Delegate to ``bound_source.async_iter_data()`` when bound.

        Overrides ``SourceNodeBase.async_iter_data()`` to route through the
        bound source's own async generator instead of wrapping ``iter_data()``
        synchronously. This ensures that dynamic sources such as
        ``PollingSource`` run their async polling loop rather than returning
        a static snapshot.

        Raises:
            UnboundSourceError: When no concrete source is attached.
        """
        self._refuse_if_job_marked("read a node of")
        source = self._bound_stream()
        if source is None:
            raise UnboundSourceError(
                f"SourceJobNode '{self._name}' has no concrete source bound. "
                "Call job.bind(sources={'<name>': source}) before running."
            )
        form = self._declared_form
        rows = aiter(source.async_iter_data())
        while True:
            try:
                with self._stored_source_read():
                    tag, data = await anext(rows)
            except StopAsyncIteration:
                break
            yield (tag, data) if form is None else self._declared_row(tag, data, form)

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return ``(tag_schema, data_schema)``, delegating to ``bound_source`` when set.

        When ``bound_source`` has the declared schema, this is a transparent
        pass-through to ``bound_source.output_schema(columns=columns, all_info=all_info)``
        so callers get the same result as querying the source directly. A narrower
        bound source (``x: int`` for a declared ``x: int | None``) is given as the
        declared schema (ITL-1112).

        When unbound, delegates to ``SourceNodeBase.output_schema()`` which includes
        system-tag schema entries derived from the declared schemas.

        Args:
            columns: Column selection config.
            all_info: If ``True``, include all available column groups.

        Returns:
            Tuple of ``(tag_schema, data_schema)``.
        """
        source, form = self._schema_binding()
        if source is None or form is not None:
            # Unbound, or bound to a narrower source given as the declared schema.
            return super().output_schema(columns=columns, all_info=all_info)
        # An inspection does no I/O: on a marked job, a schema the source learns
        # by reading (a polling source not yet polled) is refused (ITL-2210).
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        if schema_requires_io(source, config):
            self._refuse_if_job_marked("read a node of")
        return source.output_schema(columns=columns, all_info=all_info)

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        """Materialize the concrete source as a PyArrow Table.

        A narrower bound source's rows are given as rows of the declared schema
        (ITL-1112).

        Args:
            columns: Column selection config.
            all_info: If True, include all metadata columns.

        Raises:
            UnboundSourceError: When no concrete source is attached.
        """
        self._refuse_if_job_marked("read a node of")
        source = self._bound_stream()
        if source is None:
            raise UnboundSourceError(
                f"SourceJobNode '{self._name}' has no concrete source bound. "
                "Call job.bind(sources={'<name>': source}) before calling as_table()."
            )
        with self._stored_source_read():
            if self._declared_form is None:
                return source.as_table(columns=columns, all_info=all_info)
            table = source.as_table(
                columns={
                    "meta": True,
                    "source": True,
                    "system_tags": True,
                    "context": True,
                    "sort_by_tags": False,
                }
            )
        return self._declared_stream(source, self._declared_form, table).as_table(
            columns=columns, all_info=all_info
        )

    @classmethod
    def from_stream(
        cls,
        stream: StreamProtocol,
        name: str | None = None,
    ) -> "SourceJobNode":
        """Create a ``SourceJobNode`` from *stream* using three-way logic.

        The three cases are:

        1. *stream* is already a ``SourceJobNode`` — copy it, preserving the
           existing ``bound_source`` (the SJN itself is **not** used as the
           bound source).
        2. *stream* is a ``SourceNode`` (schema-only, no data) — create an
           **unbound** ``SourceJobNode`` with the same name and schemas. The
           resulting SJN has ``bound_source=None`` and the same node hash as *stream*.
        3. Any other concrete stream (``ArrowTableSource``, etc.) — create a
           **bound** ``SourceJobNode`` whose source chain includes the concrete
           stream's identity.

        Used by ``Pipeline.compile`` for each leaf of the pipeline. The stream is
        bound as any source is, so a leaf without exactly one source-id and one
        record-id system-tag column (a raw ``ArrowTableStream``) is refused
        (ITL-1126).

        Args:
            stream: The stream to wrap.
            name: Optional explicit slot name. In all three cases, when *name*
                is provided it takes precedence over the stream's own name.
                For concrete streams (Case 3), when *name* is ``None`` the slot
                name comes from ``slot_name_for``.

        Returns:
            A ``SourceJobNode`` configured according to the case above.

        Raises:
            SourceSpecMismatchError: If the stream to be bound depends on a source slot.
        """
        match stream:
            case SourceJobNode():
                # Case 1: copy — preserve bound_source, do NOT wrap the SJN itself.
                # The copy states the slot's Arrow schemas from the start: its bound
                # source is validated against them as it is constructed (ITL-640).
                node = cls(
                    name=name if name is not None else stream.name,
                    tag_schema=stream.tag_schema,
                    data_schema=stream.data_schema,
                    arrow_schemas=stream._given_arrow_schemas,  # pyright: ignore[reportPrivateUsage]  # one slot copied into another
                    bound_source=stream.bound_source,
                    _inherited_types=True,
                )
                node._take_saved_state_of(stream)
                return node
            case SourceNode():
                # Case 2: unbound — schema placeholder; SJN hash = SourceNode hash.
                node = cls(
                    name=name if name is not None else stream.name,
                    tag_schema=stream.tag_schema,
                    data_schema=stream.data_schema,
                    arrow_schemas=stream._given_arrow_schemas,  # pyright: ignore[reportPrivateUsage]  # one slot copied into another
                    bound_source=None,
                    _inherited_types=True,
                )
                node._take_saved_state_of(stream)
                return node
            case _:
                # Case 3: concrete stream — bound SJN.
                from orcapod.pipeline.source_consistency import (
                    binding_dependency_error,
                    independent_source_dependency,
                )

                # Schema and source-name inference can consult the live inputs.
                if (dependency := independent_source_dependency(stream)) is not None:
                    raise binding_dependency_error(dependency, name)
                tag_schema, data_schema = stream.output_schema()
                slot_name = name if name is not None else slot_name_for(stream)
                _require_stream_arrow_types(stream, slot_name)
                return cls(
                    name=slot_name,
                    tag_schema=tag_schema,
                    data_schema=data_schema,
                    arrow_schemas=typed_arrow_schemas(stream),
                    bound_source=stream,
                    _inherited_types=True,
                )

    @classmethod
    def _from_loaded_slot(
        cls,
        slot: SourceNode,
        bound_source: StreamProtocol | None,
        *,
        default_source_name: bool = False,
        job_backed_binding: bool = False,
    ) -> "SourceJobNode":
        """Build the job node of a slot rebuilt from a saved job (``PipelineJob.load``).

        The node takes the slot's saved hashes and saved type texts before *bound_source*
        is checked, so a column saved with a class this process registers only now
        (by building the source) is restored for the check (ITL-1138).

        Args:
            slot: The slot ``Pipeline.load`` rebuilt from the job file.
            bound_source: The source rebuilt from the saved config, if any.
            default_source_name: Whether the missing binding had an automatic name.
            job_backed_binding: Whether the missing binding read stored job results.

        Raises:
            SourceSpecMismatchError: If *bound_source* does not fit the slot.
        """
        node = cls(
            name=slot.name,
            tag_schema=slot.tag_schema,
            data_schema=slot.data_schema,
            arrow_schemas=slot._given_arrow_schemas,  # pyright: ignore[reportPrivateUsage]  # one slot copied into another
            _inherited_types=True,
        )
        node._take_saved_state_of(slot)
        node._default_source_name = default_source_name
        node._job_backed_binding = job_backed_binding
        if bound_source is not None:
            node._bind(bound_source)
        return node

    def as_node(self) -> SourceNode:
        """Return the lightweight ``SourceNode`` equivalent of this job node.

        Returns:
            A new ``SourceNode`` with the same name and schemas.
        """
        self._refuse_if_job_marked("read a node of")
        node = SourceNode(
            name=self._name,
            tag_schema=self._tag_schema,
            data_schema=self._data_schema,
            arrow_schemas=self._given_arrow_schemas,
            _inherited_types=True,
        )
        node._take_saved_state_of(self)
        return node


def _close_copy(source: object) -> None:
    """Close a source copy made for one read (a key-restricted read, ITL-2256), when
    its kind holds a connection; a kind without ``close`` holds nothing to close."""
    close = getattr(source, "close", None)
    if close is not None:
        close()


async def _send_batches(
    streams: Iterator[StreamProtocol],
    output: "WritableChannel[tuple[TagProtocol, DataProtocol]]",
) -> int:
    """Send the rows of ``streams`` to ``output``, each batch read off the event loop.

    As ``SpiralDBTableSource.async_iter_data`` reads a whole source: one thread owns
    the reader for its whole life, a batch is read only when the previous one's rows
    were sent, and when the sending stops or is cancelled that thread closes the
    reader, after a read in progress has ended (ITL-1798).

    Returns:
        The number of rows sent.
    """
    owner = ThreadPoolExecutor(max_workers=1, thread_name_prefix="source-read")
    context = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    sent = 0

    def next_batch() -> StreamProtocol | None:
        return context.run(lambda: next(streams, None))

    try:
        while True:
            stream = await loop.run_in_executor(owner, next_batch)
            if stream is None:
                break
            for pair in stream.iter_data():
                await output.send(pair)
                sent += 1
    finally:
        close = getattr(streams, "close", None)
        if close is not None:
            _ = owner.submit(close)
        owner.shutdown(wait=False)
    return sent


def _without_columns(table: pa.Table, unread: frozenset[str]) -> pa.Table:
    """``table`` without the data columns ``unread`` and their source-info columns."""
    if not unread:
        return table
    dropped = unread | {f"{constants.SOURCE_PREFIX}{c}" for c in unread}
    return table.drop_columns([c for c in table.column_names if c in dropped])


def _close_unsent(streams: Iterator[StreamProtocol] | None) -> None:
    """Close snapshot batch streams a source node was admitted with and did not
    send (a generator: ``close``), if any."""
    close = getattr(streams, "close", None)
    if callable(close):
        _ = close()


async def _send_record_batches(
    streams: Iterator[StreamProtocol],
    output: RecordBatchOutput,
    convert: Callable[[StreamProtocol], pa.Table],
    *,
    unread: frozenset[str] = frozenset(),
    kept: list[pa.RecordBatch] | None = None,
) -> int:
    """Send each stream of ``streams`` into ``output`` as record batches, as it is read.

    As ``_send_batches`` reads (ITL-1798): one thread owns the reader for its whole
    life and reads and converts one stream at a time, the next only once the previous
    one was sent; when the sending stops, fails or is cancelled that thread closes the
    reader, after a read in progress has ended (ITL-1347, stage 5a).

    Args:
        streams: The batches of a node's rows, read as they are asked for.
        output: The node's output channel.
        convert: Gives the table a batch's stream is sent as.
        unread: Data columns left out of what is sent (after ``kept`` takes it).
        kept: When given, receives every converted table's record batches before
            ``unread`` is left out.

    Returns:
        The number of rows sent.
    """
    owner = ThreadPoolExecutor(max_workers=1, thread_name_prefix="source-read")
    context = contextvars.copy_context()
    loop = asyncio.get_running_loop()

    def next_table() -> pa.Table | None:
        """Advance ``streams`` and convert the stream it gives, both on the reader
        thread that owns the scan.

        Returns:
            The next table to send, or ``None`` only when ``streams`` is exhausted.
        """
        stream = next(streams, None)
        return None if stream is None else convert(stream)

    sent = 0
    try:
        while True:
            table = await loop.run_in_executor(owner, context.run, next_table)
            if table is None:
                break
            if kept is not None:
                kept.extend(b for b in table.to_batches() if b.num_rows)
            for batch in _without_columns(table, unread).to_batches():
                if batch.num_rows:
                    await output.send(batch)
                    sent += batch.num_rows
    finally:
        close = getattr(streams, "close", None)
        if close is not None:
            _ = owner.submit(close)
        owner.shutdown(wait=False)
    return sent


def _close(rows: Iterator[Any]) -> None:
    """Close an iterator that can be closed (a generator); others hold nothing."""
    close = getattr(rows, "close", None)
    if callable(close):
        _ = close()
