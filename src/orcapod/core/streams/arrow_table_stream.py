from __future__ import annotations

import itertools
import logging
import threading
from collections.abc import Callable, Collection, Iterator
from datetime import datetime
from typing import Any, Self, cast

import pyarrow as pa

from orcapod import contexts
from orcapod.core.base import ContentIdentifiableBase
from orcapod.core.datagrams import Data, Tag
from orcapod.core.identity_chains import refuse_identity_io
from orcapod.core.output_bindings import MaterializedOutput, capture_output_bindings
from orcapod.core.streams.base import (
    ZERO_ROW_INPUT_COLUMNS,
    StreamBase,
    check_head_size,
)
from orcapod.core.streams.view import StreamView
from orcapod.errors import InputValidationError
from orcapod.hashing.orcapod_table import OrcapodTable
from orcapod.hashing.prefetch import prefetched_rows
from orcapod.protocols.core_protocols import StreamProtocol, TagProtocol
from orcapod.protocols.core_protocols.pod import StreamProducerProtocol
from orcapod.protocols.hashing_protocols import (
    IdentityChains,
    IdentityWalkProtocol,
    PipelineElementProtocol,
    SemanticHasherProtocol,
)
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, ContentHash, Schema, SourceInfoValue
from orcapod.utils import arrow_utils, schema_utils

logger = logging.getLogger(__name__)


class WholeRead:
    """A projected source node's whole read, made once, when its rows are first read.

    A job reads a source node with only the data columns its successors keep
    (ITL-1798). The node's output is still main's own class (``ArrowTableStream``, or
    ``RowsOnRead`` on the async route), holding its zero-row table, and this object:
    the first access to its rows reads the source whole, from the snapshot pinned at
    production, and every later one (also by a shallow copy, which holds this same
    object) takes that read. It also holds the narrowed read, which a column
    selection on the output takes in place of the whole table (``projected_table``).
    An execution detail: no hash, schema, record id or stored row depends on it.
    """

    def __init__(
        self,
        read: Callable[[], ArrowTableStream],
        narrow: ArrowTableStream | None,
        keys: tuple[tuple[str, ...], tuple[str, ...]],
        num_rows: int | None,
    ) -> None:
        """Hold the narrowed read and the way to the whole one.

        Args:
            read: Returns the node's whole output, built from its table, reading the
                source whole at the version the narrowed rows were read at.
            narrow: The node's output over the narrowed read, or ``None`` when it was
                not kept (the async route sends it batch by batch): a column
                selection on the output then reads the whole output.
            keys: The tag and data keys of the whole output.
            num_rows: The whole output's row count: the narrowed read's, which holds
                the same rows; ``None`` when no read gave it (a key-restricted read
                holds fewer rows, ITL-2256): a head then shows no total.
        """
        self._read = read
        self._narrow = narrow
        self._keys = keys
        self._whole: ArrowTableStream | None = None
        self._lock = threading.Lock()
        self.num_rows: int | None = num_rows
        """The whole output's row count, or ``None`` when no read gave it."""

    @property
    def keys(self) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """The tag and data keys of the whole output."""
        return self._keys

    def __call__(self) -> ArrowTableStream:
        """The whole output, read on the first call only."""
        with self._lock:
            if self._whole is None:
                self._whole = self._read()
            return self._whole

    def projected_table(
        self,
        data_columns: Collection[str],
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
    ) -> pa.Table | None:
        """The whole output's table without the data columns not in ``data_columns``.

        As ``SourceProtocol.projected_table`` (ITL-1776): the data columns not in
        ``data_columns`` (never a tag, also a data-tag) and their source-info columns
        are left out; every other column is the whole output's.

        Returns:
            The table, or ``None`` when it would not be the whole output's table
            without those columns (a row hash, meta columns, a column not read), or
            the narrowed read was not kept: the caller then reads the whole output.
        """
        config = ColumnConfig.handle_config(columns)
        tag_keys, data_keys = self._keys
        wanted = set(data_columns)
        narrow = self._narrow
        if (
            narrow is None
            or config.content_hash
            or config.meta
            or not wanted <= set(narrow.keys()[1])
        ):
            return None
        table = narrow.as_table(columns=config)
        unread = {c for c in data_keys if c not in wanted and c not in tag_keys}
        dropped = unread | {f"{constants.SOURCE_PREFIX}{c}" for c in unread}
        return table.drop_columns([c for c in table.column_names if c in dropped])


class ArrowTableStream(MaterializedOutput, StreamBase):
    """
    An immutable stream based on a PyArrow Table.
    This stream is designed to be used with data that is already in a tabular format,
    such as data loaded from a file or database. The columns to be treated as tags are
    specified at initialization, and the rest of the columns are treated as data.
    The stream is immutable, meaning that once it is created, it cannot be modified.
    This is useful for ensuring that the data in the stream remains consistent and unchanging.

    The types of the tag and data columns are inferred from the PyArrow Table schema.

    Every column takes the large variant of its Arrow type (developer, November 14,
    2026, ITL-1122): ``string`` is ``large_string``, ``binary`` is ``large_binary``,
    ``list`` is ``large_list``, recursively. This is the one place a table becomes a
    stream, so every source (each builds its stream here, from a user's Arrow table
    too) and every operator result presents large types. Width, nullability, field
    metadata and logical types are kept; large and non-large variants hash identically.

    System columns are reserved for Orcapod.
    """

    # The table's rows are held, not computed: a run() view says "all N rows", as
    # head() does.
    _RUN_ORIGIN: str = "held"

    # A projected source node's output in a job (ITL-1798): it holds its zero-row
    # table until its rows are first read, then the whole read's (``WholeRead``).
    _row_loader: WholeRead | None = None

    def __init__(
        self,
        table: "pa.Table",
        tag_columns: Collection[str] = (),
        source_info: dict[str, SourceInfoValue] | None = None,
        producer: StreamProducerProtocol | None = None,
        upstreams: tuple[StreamProtocol, ...] = (),
        data_tags: Collection[str] = (),
        **kwargs: Any,
    ) -> None:
        """Wrap ``table`` as a stream.

        Args:
            table: The user tag and data columns.
            tag_columns: The user tag columns.
            source_info: Source-info tokens to add, by column.
            producer: The pod that produced the stream, if any.
            upstreams: The streams the producer read.
            data_tags: The tag columns that are data-tags: each is also a data
                column of the same name, stored once (specification "Referential
                Tags", section 4). Must be a subset of ``tag_columns``.
            **kwargs: Passed to ``StreamBase``.

        Raises:
            ValueError: If a tag column or a data-tag is not a tag column of
                the table, or the stream has no data column.
            InputValidationError: If a column's type is, or contains, a
                dictionary: dictionary-encoded columns are not currently supported
                (ITL-1264, ITL-1277).
                Also if a source-info token column does not have the shape of its
                data column, or a token with a list layer is null
                (``schema_utils.token_layers_fit``, ITL-1491).
                Also if a user column name begins with an underscore.
        """
        schema_utils.require_names_not_system(
            (*table.column_names, *tag_columns, *data_tags, *(source_info or ()))
        )
        super().__init__(**kwargs)
        self._initialize(
            table, tag_columns, source_info, producer, upstreams, data_tags
        )

    @classmethod
    def _from_derived_table(
        cls,
        table: pa.Table,
        *,
        tag_columns: Collection[str] = (),
        data_tags: Collection[str] = (),
        producer: StreamProducerProtocol | None = None,
        upstreams: tuple[StreamProtocol, ...] = (),
        data_context: str | contexts.DataContext | None = None,
        label: str | None = None,
        generated_record_id_column: str | None = None,
    ) -> Self:
        """Wrap a table whose system columns were built by Orcapod.

        When a source generated a record-ID field, it supplies its exact name.
        """
        stream = cls.__new__(cls)
        super(ArrowTableStream, stream).__init__(data_context=data_context, label=label)
        stream._initialize(
            table,
            tag_columns,
            None,
            producer,
            upstreams,
            data_tags,
            generated_record_id_column=generated_record_id_column,
        )
        return stream

    def _initialize(
        self,
        table: pa.Table,
        tag_columns: Collection[str],
        source_info: dict[str, SourceInfoValue] | None,
        producer: StreamProducerProtocol | None,
        upstreams: tuple[StreamProtocol, ...],
        data_tags: Collection[str],
        *,
        generated_record_id_column: str | None = None,
    ) -> None:
        self._producer = producer
        self._upstreams = upstreams
        self.generated_record_id_column = generated_record_id_column
        if upstreams:
            self._output_bindings = capture_output_bindings(*upstreams)

        # Dictionary-encoded columns are not currently supported (ITL-1264,
        # ITL-1277): every source and operator result becomes a stream here, so this
        # refuses them all, tags and data alike.
        if found := schema_utils.dictionary_columns(table.schema):
            raise schema_utils.dictionary_columns_error(found, tag_columns, data_tags)
        # Nor are columns of a type the schema hash rejects (a union, a list view, a
        # run-end-encoded type; developer, November 21, 2026, ITL-640): a stream's
        # identity is its Arrow schema hash, which cannot hold them.
        if found := schema_utils.schema_hash_rejected_columns(table.schema):
            raise schema_utils.schema_hash_rejected_columns_error(
                found, tag_columns, data_tags
            )

        # Check before normalization so an invalid value is reported with its column.
        self._require_valid_system_tags(table)
        # Every table Orcapod presents is in its large variants (ITL-1122).
        table = arrow_utils.normalize_table_to_large_types(table, keep_null=True)

        data_table, data_context_table = arrow_utils.split_by_column_groups(
            table, [constants.CONTEXT_KEY]
        )
        if data_table is None:
            # TODO: provide better error message
            raise ValueError(
                "Table must contain at least one column to be used as a stream."
            )
        table = data_table

        if data_context_table is None:
            data_context_table = pa.table(
                {
                    constants.CONTEXT_KEY: pa.array(
                        [contexts.get_default_context_key()] * len(table),
                        pa.large_string(),
                    )
                },
                schema=pa.schema(
                    [pa.field(constants.CONTEXT_KEY, pa.large_string(), nullable=False)]
                ),
            )

        prefix_info = {constants.SOURCE_PREFIX: source_info}

        # determine tag columns first and then exclude any source info
        self._tag_columns = tuple(c for c in tag_columns if c in table.column_names)
        self._system_tag_columns = tuple(
            c for c in table.column_names if c.startswith(constants.SYSTEM_TAG_PREFIX)
        )
        self._all_tag_columns = self._tag_columns + self._system_tag_columns
        if delta := set(tag_columns) - set(self._tag_columns):
            raise ValueError(
                f"Specified tag columns {delta} are not present in the table."
            )
        if unknown := set(data_tags) - set(self._tag_columns):
            raise ValueError(
                f"Data-tags {sorted(unknown)} are not tag columns of the stream."
            )
        # A data-tag is one column in both roles: a tag, and a data column of
        # the same name (tag order).
        self._data_tags = tuple(c for c in self._tag_columns if c in set(data_tags))
        tag_only = tuple(c for c in self._all_tag_columns if c not in self._data_tags)
        table, prefix_tables = arrow_utils.prepare_prefixed_columns(
            table,
            prefix_info,
            exclude_columns=tag_only,
        )
        # now table should only contain tag columns and data columns
        # Data-tags come first among the data columns, in tag order, then the other
        # data columns in table order (developer decision, November 17, 2026,
        # ITL-1205): a table built from rows lays a data-tag out among the tags, so
        # this is the order of every row, on every path. Only the keys follow it: the
        # table keeps its column order, and no stream, schema, row or table hash
        # depends on the order of a stream's columns.
        self._data_columns = self._data_tags + tuple(
            c
            for c in table.column_names
            if c not in tag_only and c not in self._data_tags
        )
        # No user column name holds the source-info separator (ITL-1154).
        schema_utils.require_names_without_separator(
            (*self._tag_columns, *self._data_columns)
        )
        self._table = table
        self._source_info_table = prefix_tables[constants.SOURCE_PREFIX]
        self._data_context_table = data_context_table
        # A token's list layers are its data's outer list layers, and a token with
        # a layer is never null (developer, November 27, 2026, ITL-1491). Every
        # source, operator result and table built from rows becomes a stream here,
        # so this is the one check: types and validity only, no value read.
        if found := schema_utils.token_shape_violations(
            self._table, self._source_info_table, self._data_columns
        ):
            raise schema_utils.token_shape_error(found)

        if len(self._data_columns) == 0:
            raise ValueError(
                "No data columns found in the table. At least one data column is required."
            )

        # Respect Arrow nullable flags as-is (after optional inference above):
        # nullable=True → T | None, nullable=False → T.
        # The tag schema lists the tags in tag order, as ``keys()`` does and as the
        # data schema follows ``_data_columns``; never in table layout (ITL-1365).
        names = set(self._table.column_names)
        tag_schema = pa.schema(
            self._table.schema.field(name)
            for name in dict.fromkeys(self._tag_columns)
            if name in names
        )
        system_tag_schema = pa.schema(
            self._table.schema.field(name)
            for name in dict.fromkeys(self._system_tag_columns)
            if name in names
        )
        all_tag_schema = arrow_utils.join_arrow_schemas(tag_schema, system_tag_schema)
        data_schema = pa.schema(
            self._table.schema.field(name) for name in self._data_columns
        )

        self._tag_schema = tag_schema
        self._system_tag_schema = system_tag_schema
        self._all_tag_schema = all_tag_schema
        self._data_schema = data_schema

        self._cached_elements: list[tuple[TagProtocol, Data]] | None = None
        self._update_modified_time()  # set modified time to now

    def _load_rows(self) -> None:
        """Take the whole read's rows, when this stream holds only its zero-row table."""
        loader = self._row_loader
        if loader is None:
            return
        whole = loader()
        self._table = whole._table
        self._source_info_table = whole._source_info_table
        self._data_context_table = whole._data_context_table
        # Cleared last: a reader that finds no loader finds the whole rows.
        self._row_loader = None

    @staticmethod
    def _require_valid_system_tags(table: pa.Table) -> None:
        """Require non-null string values in every system-tag column."""
        for index, field in enumerate(table.schema):
            name = field.name
            if not name.startswith(constants.SYSTEM_TAG_PREFIX):
                continue
            if not (
                pa.types.is_string(field.type)
                or pa.types.is_large_string(field.type)
                or pa.types.is_string_view(field.type)
            ):
                raise InputValidationError(
                    f"System-tag column {name!r} must be a string, got {field.type}."
                )
            if table.column(index).null_count:
                raise InputValidationError(
                    f"System-tag column {name!r} contains null values."
                )

    @property
    def _content_hash_depends_on_bindings(self) -> bool:
        """Raw tables have no producer or upstream bindings in their legacy hash."""
        return self._producer is not None

    def identity_structure(self) -> Any:
        self._require_current_output()
        if self._producer is not None:
            return super().identity_structure()
        # A raw stream (no producer) is its table, its tag columns and its data-tags,
        # none of them in an order the input chose (developer, November 18 and 19,
        # 2026, ITL-1227): the table in its canonical row order (``_identity_table``),
        # hashed whole by the Arrow table handler, and the names as sorted tuples.
        refuse_identity_io("this stream requires hashing Arrow rows")
        return (
            self.__class__.__name__,
            # A table Orcapod built: hashed by ``hash_table`` (Orcapod's float rule),
            # never as a pyarrow value (ITL-1179).
            OrcapodTable(self._identity_table()),
            tuple(sorted(self._tag_columns)),
        ) + (
            # Only when there is one: a plain stream keeps its identity, and a stream
            # with data-tags and a plain one over one table differ (ITL-1023).
            (("data_tags", tuple(sorted(self._data_tags))),) if self._data_tags else ()
        )

    @property
    def data_tags(self) -> tuple[str, ...]:
        """The data-tags: tag columns that are also data columns (tag order)."""
        return self._data_tags

    def _identity_table(self) -> "pa.Table":
        """Return the table ``identity_structure`` hashes, its rows in canonical order.

        Developer decisions, November 18 and 19, 2026 (ITL-1227): a raw stream's identity
        depends on neither the order of its rows nor that of its columns: "take the
        data, order it as we had agreed and then hash the entirety of the arrow table".
        The table holds every column group but the per-row content hash: user tags,
        system tags, data, source info, data context and meta columns. Its rows are put
        in the canonical row order of an identity table
        (``arrow_utils.canonical_identity_row_order``: a value sort over a closed list
        of column types, ties settled by each tied row's own hash), and the table is
        hashed whole, once, by the Arrow table handler (``hash_table``, ``arrow_v1``),
        which covers its schema and ignores column order: a stream with no rows still
        commits to its columns. A row that occurs twice is there twice. There is no
        special case for no rows, no tag column, tied tags, list tags or library values.

        THIS RULE IS A HASH INPUT AND MUST NOT CHANGE.

        Returns:
            The identity table in canonical row order.
        """
        table = self._assemble_table(
            ColumnConfig(meta=True, context=True, source=True, system_tags=True),
            limit=None,
        )
        return arrow_utils.canonical_identity_row_order(
            table, self._tag_columns, self.data_context.arrow_hasher
        )

    _identity_origin: StreamProtocol | None = None

    def content_hash(self, hasher: SemanticHasherProtocol | None = None) -> ContentHash:
        """Keep the original stream's attribution when materializing its rows."""
        with self._identity_lock:
            self._require_current_output()
            if self._identity_origin is not None:
                return self._identity_origin.content_hash(hasher)
            return super().content_hash(hasher)

    def _identity_chains(self, walk: IdentityWalkProtocol) -> IdentityChains:
        """A row build represents the original stream for the new chains."""
        self._require_current_output()
        if self._identity_origin is not None:
            return walk.visit(self._identity_origin)
        return super()._identity_chains(walk)

    def _identity_inputs(self) -> tuple[StreamProtocol, ...]:
        """A table without a producer hashes as a root."""
        return self.upstreams if self.producer is not None else ()

    def _identity_leaf(
        self, walk: IdentityWalkProtocol
    ) -> tuple[str | None, ContentHash | None] | None:
        """Use the canonical table digest as the source entry of a raw stream."""
        if self.producer is None:
            digest = (
                ContentIdentifiableBase.content_hash(self, walk.hasher)
                if walk.include_sources
                else None
            )
            return None, digest
        return super()._identity_leaf(walk)

    def pipeline_identity_structure(self) -> Any:
        self._require_current_output()
        if self._producer is None or not isinstance(
            self._producer, PipelineElementProtocol
        ):
            # A stream with no pipeline producer is a root: the Arrow schemas of its
            # Python output schema's columns, from the table it holds (ITL-640).
            from orcapod.utils.schema_utils import arrow_schema_identity

            tag_schema, data_schema = self.output_schema()
            held = self._table.schema
            return arrow_schema_identity(
                pa.schema([held.field(name) for name in tag_schema]),
                pa.schema([held.field(name) for name in data_schema]),
                self.data_context,
            )
        return super().pipeline_identity_structure()

    @property
    def last_modified(self) -> datetime | None:
        """Return the materialized output's timestamp while its bindings are current."""
        self._require_current_output()
        return super().last_modified

    @property
    def producer(self) -> StreamProducerProtocol | None:
        return self._producer

    @property
    def upstreams(self) -> tuple[StreamProtocol, ...]:
        self._require_current_output()
        return self._upstreams

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """
        Returns the keys of the tag and data columns in the stream.
        This is useful for accessing the columns in the stream.
        """
        tag_columns = self._tag_columns
        self._require_current_output()
        columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
        # TODO: add standard parsing of columns
        if columns_config.system_tags:
            tag_columns += self._system_tag_columns
        return tag_columns, self._data_columns

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """
        Returns the types of the tag and data columns in the stream.
        This is useful for accessing the types of the columns in the stream.
        """
        # normalize column config
        self._require_current_output()
        columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
        # TODO: consider using MappingProxyType to avoid copying the dicts
        converter = self.data_context.type_converter
        if columns_config.system_tags:
            tag_schema = self._all_tag_schema
        else:
            tag_schema = self._tag_schema
        return (
            converter.arrow_schema_to_python_schema(tag_schema),
            converter.arrow_schema_to_python_schema(self._data_schema),
        )

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        """
        Returns the underlying table representation of the stream.
        This is useful for converting the stream to a table format.
        """
        columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
        return self._assemble_table(columns_config, limit=None)

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first ``n`` rows of the table this stream holds.

        With ``sort_by_tags`` (or ``all_info``) the rows use the same presentation
        order as ``as_table``. Requested content hashes are computed only for the
        displayed rows. See ``StreamBase.head``.
        """
        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        # Read once: a concurrent full read of this stream clears it after taking the
        # whole rows (``_load_rows``), and its count is then the table's.
        loader = self._row_loader
        table = self._assemble_table(config, limit=n)
        return StreamView.of_rows(
            self,
            table,
            tag_columns=self.keys(columns=config)[0],
            total_rows=self._table.num_rows if loader is None else loader.num_rows,
        )

    def _typed_zero_row_table(self) -> "pa.Table":
        """This stream's table cut to no rows: its own Arrow types, no row assembled."""
        return self._assemble_table(ZERO_ROW_INPUT_COLUMNS, limit=0)

    def _assemble_table(
        self, columns_config: ColumnConfig, limit: int | None
    ) -> "pa.Table":
        """Return the stream's rows with the column groups of ``columns_config``.

        Args:
            columns_config: The column groups to include, and whether to sort by tags.
            limit: Assemble the first ``limit`` rows in presentation order;
                ``None`` for all of them.
        """
        self._require_current_output()
        if limit != 0:
            self._load_rows()
        output_table = self._table
        data_context_table = self._data_context_table
        source_info_table = self._source_info_table
        sort_by_tags = columns_config.sort_by_tags and (
            bool(self._tag_columns) or columns_config.system_tags
        )
        indices = None
        if limit is not None:
            if sort_by_tags:
                # A zero-row head still validates the tag types without loading rows.
                candidates = output_table if limit else output_table.slice(0, 0)
                indices = arrow_utils.tag_sort_indices(
                    candidates, tuple(self._tag_columns)
                )
            if indices is None:
                output_table = output_table.slice(0, limit)
                data_context_table = data_context_table.slice(0, limit)
                source_info_table = source_info_table.slice(0, limit)
            else:
                selected = indices.slice(0, limit)
                output_table = output_table.take(selected)
                # Arrow's take loses the row count on a table with no columns.
                data_context_table = (
                    data_context_table.take(selected)
                    if data_context_table.num_columns
                    else data_context_table.slice(0, len(selected))
                )
                source_info_table = (
                    source_info_table.take(selected)
                    if source_info_table.num_columns
                    else source_info_table.slice(0, len(selected))
                )

        uses_table_rows = (
            getattr(self.iter_data, "__func__", None) is ArrowTableStream.iter_data
        )

        def hashes() -> pa.Array[Any]:
            if indices is None:
                rows = self.iter_data()
                if limit is not None:
                    rows = itertools.islice(rows, limit)
                datas = [data for _, data in rows]
            elif uses_table_rows:
                datas = list(self._data_rows(output_table, source_info_table))
                self._require_current_output()
            else:
                positions = cast("list[int]", indices.slice(0, limit).to_pylist())
                wanted = set(positions)
                selected_data = {
                    i: data
                    for i, (_, data) in enumerate(
                        itertools.islice(
                            self.iter_data(), max(positions, default=-1) + 1
                        )
                    )
                    if i in wanted
                }
                datas = [selected_data[i] for i in positions]
            # What hashing the rows needs is fetched together, and the rows are
            # hashed from that batch (ITL-1789).
            with prefetched_rows(
                datas,
                self.data_context.type_converter,
                self.data_context.semantic_hasher,
            ):
                return pa.array(
                    [str(data.content_hash()) for data in datas],
                    type=pa.large_string(),
                )

        def shape(carried: "pa.Table") -> "pa.Table":
            table_stack = (carried,)
            if columns_config.context:
                table_stack += (data_context_table,)
            if columns_config.source:
                table_stack += (source_info_table,)
            table = arrow_utils.hstack_tables(*table_stack)
            if sort_by_tags and limit is None:
                # The presentation sort (the identity has no row order, see
                # ``_identity_table``). A stream with no tag column is sorted only when
                # the system tags are asked for. The system tags stay in the table
                # through the sort: they break ties between equal tags.
                table = arrow_utils.sort_by_tag_columns(table, tuple(self._tag_columns))
            if not columns_config.system_tags:
                table = table.drop_columns(list(self._system_tag_columns))
            return table

        return arrow_utils.with_content_hash_column(
            output_table,
            columns_config.content_hash,
            hashes,
            shape,
            nullable=False,
            deferred_context_key=self.data_context_key if uses_table_rows else None,
        )

    def clear_cache(self) -> None:
        """
        Resets the cached elements of the stream.
        This is useful for re-iterating over the stream.
        """
        self._cached_elements = None

    def _iter_tags(self, table: pa.Table) -> Iterator[Tag]:
        """Build this stream's tags in table order."""
        return Tag.rows_of(table, self.data_context)

    def _data_rows(self, table: pa.Table, source_info: pa.Table) -> Iterator[Data]:
        """Build data rows with the Arrow types of their source-info columns."""
        rows = table.select(self._data_columns)
        for name in source_info.column_names:
            rows = rows.append_column(source_info.schema.field(name), source_info[name])
        return Data.rows_of(rows, self.data_context)

    def iter_data(self) -> Iterator[tuple[TagProtocol, Data]]:
        """Iterates over the rows of the stream as ``(Tag, Data)`` pairs.

        Every row of the backing table is yielded exactly once, in table order,
        regardless of how the tag, data and source-info columns are chunked.

        Yields:
            A ``(Tag, Data)`` tuple for each row.
        """
        self._require_current_output()
        self._load_rows()
        # TODO: make it work with table batch stream
        if self._cached_elements is None:
            cached_elements = []
            tag_columns = list(self._all_tag_columns)
            # The table is prepared once for all of its rows (ITL-1348): building
            # ``Tag(row)`` and ``Data(row)`` from one-row slices normalized every row
            # three times and split its columns again.
            rows = self._table
            tags = self._iter_tags(rows.select(tag_columns)) if tag_columns else None
            for data in self._data_rows(rows, self._source_info_table):
                # A fresh empty tag per row, so rows never share one object.
                tag = next(tags) if tags is not None else Tag({})

                self._require_current_output()
                yield tag, data

                cached_elements.append((tag, data))
            self._cached_elements = cached_elements
        else:
            if self._output_bindings:
                for row in self._cached_elements:
                    self._require_current_output()
                    yield row
            else:
                yield from self._cached_elements
        if self._output_bindings:
            self._require_current_output()

    def __repr__(self) -> str:
        refs = f", data_tags={self._data_tags}" if self._data_tags else ""
        return (
            f"{self.__class__.__name__}(table={self._table.column_names}, "
            f"tag_columns={self._tag_columns}{refs})"
        )


def pending_whole_read(stream: object) -> WholeRead | None:
    """The whole read ``stream`` has yet to make, or ``None`` (ITL-1798).

    Only a projected source node's output whose rows were not read yet has one: a
    column selection on it then takes the narrowed read (``WholeRead.projected_table``).
    """
    if isinstance(stream, ArrowTableStream):
        return stream._row_loader  # pyright: ignore[reportPrivateUsage]  # this module's class
    return None
