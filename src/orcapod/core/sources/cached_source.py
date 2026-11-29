from __future__ import annotations


import logging
import re
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from collections.abc import Iterator
from typing import Any, ClassVar, TYPE_CHECKING, cast

import pyarrow as pa
from typing_extensions import override

from orcapod import contexts
from orcapod.core.data_tags import stream_data_tags
from orcapod.config import OrcapodConfig
from orcapod.core.identity_chains import reading_identity_chains
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.source_ids import parse_source_id
from orcapod.core.sources.stream_builder import (
    require_supported_nullable_types,
    source_stream,
    validate_source_table,
)
from orcapod.errors import (
    CachedSourceChangedRowError,
    CachedSourceIdMismatchError,
    InputValidationError,
    UnboundSourceError,
    UnstorableColumnError,
)
from orcapod.core.streams.base import (
    typed_arrow_schemas,
    check_head_size,
    schema_requires_io,
    typed_zero_row_table,
)
from orcapod.core.streams.view import (
    ViewStatus,
    StreamView,
    head_of,
)
from orcapod.contexts.stored import (
    data_context_field,
    require_storable,
    keep_rows_of_data_context,
    require_same_data_context,
    account_for_stale_tables,
    find_stale_tables,
    report_rows_of_other_data_contexts,
    with_data_context,
)
from orcapod.protocols.core_protocols import (
    DataProtocol,
    SourceProtocol,
    StreamProtocol,
    TagProtocol,
)
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.system_constants import SOURCE_DB_SCHEMA_VERSION, constants
from orcapod.types import ColumnConfig, Schema
from orcapod.utils import arrow_utils, schema_utils

if TYPE_CHECKING:
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream
    from orcapod.protocols.database_protocols import DatabaseRegistryProtocol
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.types import ContentHash

logger = logging.getLogger(__name__)

SOURCE_RECORDED_AT_COL = "__recorded_at"
"""The cache table's column saying when the cache wrote a row (ITL-1396).

Stored only: appended after the record hashes are computed, so it is in no hash, record
id or source-info token, and dropped by every read of the cache, so no stream presents
it. A row delivered again is not written again and keeps its first time. Nothing
selects rows by it today.
"""

_CHANGED_ROWS_NAMED = 5
"""How many record ids a ``CachedSourceChangedRowError`` names before the count."""


@dataclass
class _PreparedCacheRead:
    """A checked delivery and the rows enclosing caches can read from it."""

    cache: CachedSource
    stream: ArrowTableStream
    delivery: pa.Table | None
    seen: datetime | None
    reads_prepared_cache: bool


class _AppendPreviewUnavailable(Exception):
    """The real append must supply the rows to present to an enclosing cache."""

    def __init__(
        self, cache: CachedSource, delivery: pa.Table | None, seen: datetime | None
    ) -> None:
        super().__init__()
        self.cache = cache
        self.delivery = delivery
        self.seen = seen


@dataclass
class _CacheReadPreparation:
    """The cache reads for one delivery, collected before any of them publish."""

    reads: list[_PreparedCacheRead] = field(default_factory=list)
    published: int = 0
    publishing: bool = False


_PREPARED_CACHE_READS: ContextVar[_CacheReadPreparation | None] = ContextVar(
    "prepared_source_cache_reads", default=None
)


def has_unpublished_cache_reads() -> bool:
    """Whether the current read has used rows from an unpublished cache delivery."""
    preparation = _PREPARED_CACHE_READS.get()
    return bool(
        preparation
        and len(preparation.reads) > preparation.published
        and not preparation.publishing
    )


def _recorded_at_field() -> "pa.Field[pa.DataType]":
    """The ``__recorded_at`` field of a cached-source table: a UTC instant, never null."""
    return pa.field(
        SOURCE_RECORDED_AT_COL, pa.timestamp("us", tz="UTC"), nullable=False
    )


class CachedSource(RootSource):
    """DB-backed wrapper around a source that caches every data.

    Accepts any ``SourceProtocol`` implementation as the inner source.
    Implements ``StreamProtocol`` transparently so downstream consumers
    are unaware of caching.  Cache table is scoped to the source's
    ``content_hash()`` — each unique source gets its own table.

    Behavior:
        - Cache is **always on**.
        - On first access, live source data is stored in the cache table
          (deduped by per-row content hash), each row with the time the cache
          wrote it (``__recorded_at``, stored only).
        - Returns the union of all cached data (cumulative across runs).
        - A row delivered under a record id the cache holds with other content is
          refused before anything is written (``CachedSourceChangedRowError``,
          ITL-1396): a record id names one row, whether it is made from key columns
          or from the row's position.
        - A cache table that already holds two contents for one record id (written
          by two writers at the same moment, or by hand) is refused with the same
          error on read when the stored schema identifies the generated record-id
          column.

    Semantic guarantee:
        The cache is a correct cumulative record.  The union of cache + live
        data is the full set of data ever available from that source.

    A restricted source (``SpiralDBTableSource.where`` or ``limit=``, ITL-1218) is
    refused: a restriction is not part of the source's identity, so its rows would be
    kept under the whole table's identity and read back by every cache of that table.

    Example::

        source = ArrowTableSource(table, tag_columns=["id"])
        cached = CachedSource(source, cache_database=db)
        # or equivalently:
        cached = source.cached(cache_database=db)
    """

    SOURCE_KIND: ClassVar[str] = "cached"
    """Config type key of this source. Not in its source id: it has its wrapped source's."""
    SOURCE_VERSION: ClassVar[int] = 1
    """The version of this kind's implementation (ITL-1425); not in its source id."""
    TABLE_IS_ROWS: ClassVar[bool] = True

    HASH_COLUMN_NAME = "_record_hash"

    _STORED_ONLY_COLUMNS: ClassVar[list[str]] = [
        HASH_COLUMN_NAME,
        SOURCE_RECORDED_AT_COL,
        constants.DATA_CONTEXT_COL,
    ]
    """The cache table's own columns, which no read of the cache presents."""

    REPORTS_WHAT_IT_READS: ClassVar[bool] = False
    """It reads its cache, which holds what earlier reads stored (``explain()``, ITL-1402)."""

    # Set once a read has reported the cached rows it skipped.
    _skipped_rows_reported: bool = False
    # Set once a cache table found at the older layout has been accounted for.
    _stale_tables_checked: bool = False
    # Whether the cache table was found to hold this source's rows only (ITL-1425).
    _source_ids_checked: bool = False

    def __init__(
        self,
        source: SourceProtocol,
        cache_database: ArrowDatabaseProtocol,
        cache_path_prefix: tuple[str, ...] = (),
        cache_path: tuple[str, ...] | None = None,
        label: str | None = None,
        data_context: str | contexts.DataContext | None = None,
        config: OrcapodConfig | None = None,
    ) -> None:
        """Wrap ``source`` in a cache kept in ``cache_database``.

        The cached source has its wrapped source's ``source_id`` (ITL-1425): its rows
        are that source's rows, with that source's system tags and tokens; a cache is
        not another implementation reading the data.

        Raises:
            ValueError: If ``source`` is restricted (a condition or a limit).
        """
        from orcapod.pipeline.restrictions import refuse_restricted_cache_input

        refuse_restricted_cache_input(source)
        if data_context is None:
            data_context = source.data_context_key
        super().__init__(
            label=label,
            data_context=data_context,
            config=config,
        )
        # A database that cannot store the cache's own columns refuses it now,
        # before anything is read (ITL-1162). The source's columns are checked
        # when they are written.
        try:
            require_storable(
                cache_database,
                pa.schema([_recorded_at_field(), data_context_field()]),
            )
        except UnstorableColumnError as exc:
            exc.add_context(node_label=self.label)
            raise
        self._source: SourceProtocol = source
        self._cache_database = cache_database
        self._cache_path_prefix = cache_path_prefix
        self._explicit_cache_path = cache_path
        self._cached_stream: ArrowTableStream | None = None
        # The wrapped source's modified time when the cache last took in its rows, or
        # last found it had them all (ITL-1102): a check compares it with the wrapped
        # source's time, not with what the wrapped source's own check returned.
        self._source_seen: datetime | None = self._source_modified_time()
        # The record hashes of the rows the merged stream presents, recorded when it is
        # built; ``None`` before a build. A cache shared with another source can hold
        # rows this source has not presented yet (ITL-1102).
        self._presented_hashes: set[bytes] | None = None

    # -------------------------------------------------------------------------
    # Serialization
    # -------------------------------------------------------------------------

    def to_config(
        self, db_registry: DatabaseRegistryProtocol | None = None
    ) -> dict[str, Any]:
        """Serialize this CachedSource configuration to a JSON-compatible dict.

        Args:
            db_registry: Optional registry. When provided, the cache database
                config is registered (deduplicated) and replaced by its key
                string.  When None, the full database config is embedded inline.

        Returns:
            Dict containing the inner source config, cache database config,
            cache path prefix, and resolved cache path (for cache-only loading).
        """
        db_config = self._cache_database.to_config()
        if db_registry is not None:
            cache_db_ref = db_registry.register(db_config)
        else:
            cache_db_ref = db_config

        # All sources accept db_registry — always forward it so nested
        # CachedSources can also deduplicate their cache database configs.
        inner_source_config = self._source.to_config(db_registry=db_registry)

        return {
            "source_type": self.SOURCE_KIND,
            "inner_source": inner_source_config,
            "cache_database": cache_db_ref,
            "cache_path_prefix": list(self._cache_path_prefix),
            # The path without its layout component, as ``cache_path`` takes it.
            "cache_path": list(self._unversioned_cache_path),
            # Note: identity fields (content_hash, pipeline_hash, etc.) intentionally
            # omitted: a cache has its wrapped source's identity, which the inner
            # source's config carries; a proxy for a cache config that cannot be
            # rebuilt takes it from there (serialization._source_proxy_from_config).
        }

    @classmethod
    def from_config(
        cls,
        config: dict[str, Any],
        db_registry: DatabaseRegistryProtocol | None = None,
    ) -> CachedSource:
        """Reconstruct a CachedSource from a config dict.

        If the inner source cannot be resolved (e.g. it requires live data
        that is unavailable), ``resolve_source_from_config`` returns a
        ``SourceProxy`` preserving the original source's identity.  The
        CachedSource can still serve data from its cache database.

        Args:
            config: Dict as produced by ``to_config``.
            db_registry: Optional registry. When ``cache_database`` is a
                string key, it is resolved via ``db_registry.resolve()``.
                When None and the cache_database value is a string key,
                a ValueError is raised.

        Returns:
            A new CachedSource constructed from the config.
        """
        from orcapod.pipeline.serialization import (
            resolve_database_from_config,
            resolve_source_from_config,
        )

        cache_db_ref = config["cache_database"]
        if isinstance(cache_db_ref, str):
            if db_registry is None:
                raise ValueError(
                    f"cache_database is a registry key {cache_db_ref!r} but no "
                    "db_registry was provided."
                )
            cache_db = resolve_database_from_config(db_registry.resolve(cache_db_ref))
        else:
            cache_db = resolve_database_from_config(cache_db_ref)

        # All sources accept db_registry — always forward it so nested
        # CachedSources can resolve their own cache database references.
        # A saved restricted source never produces a cache, also when the source
        # cannot be rebuilt and a proxy (which carries no restriction) stands in.
        from orcapod.pipeline.restrictions import refuse_restricted_cache_config

        refuse_restricted_cache_config(config["inner_source"])
        inner_source = resolve_source_from_config(
            config["inner_source"], fallback_to_proxy=True, db_registry=db_registry
        )

        return cls(
            source=inner_source,
            cache_database=cache_db,
            cache_path_prefix=tuple(config.get("cache_path_prefix", ())),
            cache_path=tuple(config["cache_path"]) if "cache_path" in config else None,
        )

    # -------------------------------------------------------------------------
    # Identity — delegate to wrapped source
    # -------------------------------------------------------------------------

    @property
    @override
    def _content_hash_depends_on_bindings(self) -> bool:
        """Use the live memo whenever the wrapped preimage may follow a binding."""
        if isinstance(self._source, RootSource):
            return self._source._content_hash_depends_on_bindings
        return True

    def identity_structure(self) -> Any:
        return self._source.identity_structure()

    @override
    def content_hash(self, hasher: SemanticHasherProtocol | None = None) -> ContentHash:
        """Reuse a polling delegate's preimage digest during a chain read."""
        if type(self) is CachedSource and reading_identity_chains():
            if hasher is None:
                hasher = self.data_context.semantic_hasher
            cached = memoized_polling_content_hash(self, hasher)
            if cached is not None:
                return cached
        return super().content_hash(hasher)

    @property
    def source_id(self) -> str:
        """The wrapped source's source id: the cache presents that source's rows."""
        return self._source.source_id

    @property
    def source_name(self) -> str:
        """The name part of the wrapped source's source id."""
        return parse_source_id(self._source.source_id).name

    @property
    @override
    def _resolved_key_columns(self) -> tuple[str, ...] | None:
        """The wrapped source's key columns, or ``None`` when it is not a root source."""
        if isinstance(self._source, RootSource):
            return self._source._resolved_key_columns
        return None

    @override
    def _identity_pipeline_hash(self, hasher: SemanticHasherProtocol) -> ContentHash:
        """Use the wrapped source's schema guard before inspecting cached structure."""
        if isinstance(self._source, RootSource) and schema_requires_io(
            self._source, ColumnConfig()
        ):
            return self._source._identity_pipeline_hash(hasher)
        return super()._identity_pipeline_hash(hasher)

    @override
    def _identity_node_pipeline_hash(
        self, hasher: SemanticHasherProtocol
    ) -> ContentHash:
        """Use the wrapped source's pending structure until its schema is known."""
        if isinstance(self._source, RootSource) and schema_requires_io(
            self._source, ColumnConfig()
        ):
            return self._source._identity_node_pipeline_hash(hasher)
        return super()._identity_node_pipeline_hash(hasher)

    def _compute_arrow_schemas(self) -> "tuple[pa.Schema, pa.Schema]":
        """The wrapped source's Arrow schemas: the cache stores that source's rows."""
        schemas = typed_arrow_schemas(self._source)
        for schema in schemas:
            require_supported_nullable_types(schema)
        return schemas

    # -------------------------------------------------------------------------
    # Cache path — scoped to source's content hash
    # -------------------------------------------------------------------------

    @property
    def _unversioned_cache_path(self) -> tuple[str, ...]:
        """The cache path without its layout component.

        This is where Orcapod up to v0.2 stored the cache table (the old layout).
        """
        if self._explicit_cache_path is not None:
            return self._explicit_cache_path
        return self._cache_path_prefix + (
            "source",
            f"node:{self._source.content_hash().to_hex()}",
        )

    @property
    def cache_path(self) -> tuple[str, ...]:
        """Cache table path: scoped to the source's content hash, then the layout version.

        The layout version (``sdb_v2``) is always the last component, also when an
        explicit ``cache_path`` was given.
        """
        return self._unversioned_cache_path + (SOURCE_DB_SCHEMA_VERSION,)

    def _account_for_stale_tables(self) -> None:
        """Report, once per source object, cache tables of another layout.

        Without an explicit ``cache_path`` the path holds a hash that can differ between
        builds, so caches of another layout are looked for anywhere under
        ``<cache_path_prefix>/source`` (ITL-954): those are caches of any source stored
        there, and they are reported without a number of rows. With an explicit path,
        list the layouts under that path. Older layouts are left untouched.
        """
        if self._stale_tables_checked:
            return
        self._stale_tables_checked = True
        account_for_stale_tables(
            find_stale_tables(
                self._cache_database,
                name_path=self._unversioned_cache_path
                if self._explicit_cache_path is not None
                else self._cache_path_prefix + ("source",),
            ),
            delivers_side_effects=False,
            current_context=self.data_context_key,
        )

    # -------------------------------------------------------------------------
    # Stream interface — delegate schema, materialize with cache
    # -------------------------------------------------------------------------

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        return self._source.output_schema(columns=columns, all_info=all_info)

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        return self._source.keys(columns=columns, all_info=all_info)

    @property
    def cached_source(self) -> SourceProtocol:
        """The source this cache reads and keeps the rows of."""
        return self._source

    @property
    def live_source_inputs(self) -> tuple[StreamProtocol, ...]:
        """A cache can read its wrapped source live."""
        return (self._source,)

    def _can_read_cache_preview(self) -> bool:
        """Whether the wrapped source can use a preview of an inner cache's rows."""
        from orcapod.core.sources.derived_source import DerivedSource
        from orcapod.core.sources.source_proxy import SourceProxy
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        require_live_source_bindings((self,))
        source: RootSource | SourceProtocol | None = self._source
        while True:
            if isinstance(source, SourceProxy):
                source = source.delegate
            elif isinstance(source, DerivedSource):
                source = source.keyed_source_origin
            else:
                return isinstance(source, CachedSource)

    def _live_records(self) -> pa.Table:
        """Read the wrapped source's rows, each with its record hash in front.

        Raises if the source cannot provide data (e.g. an unbound ``SourceProxy``),
        or reads under a restriction (a proxy bound to a restricted source after the
        cache was built, ITL-1218): nothing is read or stored then.
        """
        from orcapod.pipeline.restrictions import refuse_restricted_cache_input

        refuse_restricted_cache_input(self._source)
        require_same_data_context(self._source.data_context_key, self.data_context_key)
        # A derivation with positional record IDs depends on the database's
        # read-back order. Leave that derivation on the ordinary read path.
        token = (
            None if self._can_read_cache_preview() else _PREPARED_CACHE_READS.set(None)
        )
        try:
            live_table = self._source.as_table(
                columns={"source": True, "system_tags": True, "meta": True}
            )
        finally:
            if token is not None:
                _PREPARED_CACHE_READS.reset(token)
        validate_source_table(live_table)
        live_table = live_table.drop(
            [
                name
                for name in live_table.column_names
                if name.startswith(constants.META_PREFIX)
            ]
        )
        if isinstance(self._source, RootSource):
            record_id = self._source._generated_record_id_column
            if record_id is not None:
                source_id, _ = arrow_utils.system_tag_column_names(
                    record_id.split(constants.BLOCK_SEPARATOR, 1)[1]
                )
                pair = [source_id, record_id]
                system_tags = [
                    name
                    for name in live_table.column_names
                    if name.startswith(constants.SYSTEM_TAG_PREFIX)
                ]
                if system_tags[-2:] != pair and all(
                    name in system_tags for name in pair
                ):
                    # Preserve the writer's generated pair in storage order
                    # even if the wrapped source reorders its output.
                    live_table = live_table.select(
                        [name for name in live_table.column_names if name not in pair]
                        + pair
                    )

        # Compute per-row record hashes for dedup: hash the full row including
        # all system tag columns.  The record_id system tag encodes row origin
        # (source_id + provenance token), so two rows that are byte-identical in
        # their data columns but originate from different positions in the source
        # will have different record_ids and must be stored as distinct entries.
        arrow_hasher = self.data_context.arrow_hasher
        record_hashes: list[bytes] = []
        for batch in live_table.to_batches():
            for i in range(len(batch)):
                # A hash stored as a value carries its label: b"<label>:<digest>".
                record_hashes.append(
                    arrow_hasher.hash_table(batch.slice(i, 1)).to_prefixed_digest()
                )

        return live_table.add_column(
            0,
            self.HASH_COLUMN_NAME,
            pa.array(record_hashes, type=pa.large_binary()),
        )

    def _prepare_ingestion(self) -> pa.Table:
        """Read and check a delivery without writing any cache rows."""
        # Before the wrapped source's rows are read: a cache of another source id is
        # refused without reading or writing any row (ITL-1425).
        self._require_rows_of_this_source()
        live_with_hash = self._live_records()
        self._account_for_stale_tables()
        # Before anything is written: a row whose record id the cache holds with
        # other content refuses the whole read (ITL-1396).
        self._require_no_changed_rows(live_with_hash)
        return live_with_hash

    def _write_delivery(self, live_with_hash: pa.Table, seen: datetime | None) -> None:
        """Write an accepted delivery, deduplicating on its stored row hash."""
        self._cache_database.add_records(
            self.cache_path,
            self._physical_delivery(live_with_hash),
            record_id_column=self.HASH_COLUMN_NAME,
            skip_duplicates=True,
        )
        self._cache_database.flush()
        self._source_seen = seen

    def _physical_delivery(self, live_with_hash: pa.Table) -> pa.Table:
        """Add the stored-only fields that participate in append validation."""
        # When the cache wrote these rows: one time for the whole write, appended
        # after the record hashes like the data context, so in no hash. A row the
        # cache already holds is skipped below and keeps its first time.
        recorded_at = _recorded_at_field()
        to_store = live_with_hash.append_column(
            recorded_at,
            pa.array(
                [datetime.now(timezone.utc)] * live_with_hash.num_rows,
                recorded_at.type,
            ),
        )
        return with_data_context(to_store, self.data_context_key)

    def _require_no_changed_rows(self, live_with_hash: pa.Table) -> None:
        """Refuse live rows that change a row the cache holds (ITL-1396).

        A record id names one row. A live row whose record id is in the cache (rows of
        the current data context) under another record hash has other content than the
        cached row: a tag, data, system-tag or source-info value differs. The rule is
        the same whether the record id is made from key columns or is the row's
        position. A live row whose record hash the cache holds is the same row again,
        and one under a new record id is a new row: both are accepted. Sources
        without a generated record id still deduplicate by record hash.

        Raises:
            CachedSourceChangedRowError: Naming the source id, the first changed
                record ids and how many rows changed. Nothing was written.
            InputValidationError: If a delivered custom tag reuses the cache's
                generated record-id column.
        """
        records = self._read_cache_table(conflicts_only=True, check_system_tags=True)
        if records is None:
            return
        id_column = getattr(self._source, "_generated_record_id_column", None)
        if id_column is not None and id_column not in live_with_hash.column_names:
            return
        stored_id_column = self._stored_record_id_column()
        if stored_id_column is None or stored_id_column not in records.column_names:
            return
        if id_column is None:
            # A public adapter may carry the writer's generated pair without
            # exposing RootSource's declaration.
            source_id_column, id_column = arrow_utils.system_tag_column_names(
                stored_id_column.split(constants.BLOCK_SEPARATOR, 1)[1]
            )
            if not {source_id_column, id_column} <= set(live_with_hash.column_names):
                return
        cached: dict[str, set[bytes | None]] = {}
        for record_id, record_hash in zip(
            cast("list[str]", records.column(stored_id_column).to_pylist()),
            records.column(self.HASH_COLUMN_NAME).to_pylist(),
            strict=True,
        ):
            cached.setdefault(record_id, set()).add(record_hash)
        changed = sorted(
            {
                record_id
                for record_id, record_hash in zip(
                    cast("list[str]", live_with_hash.column(id_column).to_pylist()),
                    live_with_hash.column(self.HASH_COLUMN_NAME).to_pylist(),
                    strict=True,
                )
                if record_id in cached and record_hash not in cached[record_id]
            }
        )
        if not changed:
            if (
                live_with_hash.num_rows
                and id_column != stored_id_column
                and stored_id_column in live_with_hash.column_names
            ):
                # Storage matches fields by name. The append would put a custom
                # value into the column used to validate stored record IDs.
                raise InputValidationError(
                    f"CachedSource over {self.source_id!r}: the cache at "
                    f"{'/'.join(self.cache_path)!r} stores generated record IDs in "
                    f"{stored_id_column!r}, which this delivery uses for custom provenance. "
                    "Nothing was written. Use a new cache path or database for this source."
                )
            return
        named = ", ".join(changed[:_CHANGED_ROWS_NAMED])
        more = len(changed) - _CHANGED_ROWS_NAMED
        remedy = "Use a new cache path or cache database for the changed data."
        if self._explicit_cache_path is None:
            remedy += (
                " With an automatic cache path, a new source id selects a new cache."
            )
        raise CachedSourceChangedRowError(
            f"CachedSource over {self.source_id!r}: the source delivered "
            f"{len(changed)} row{'s' if len(changed) != 1 else ''} whose record id "
            f"the cache at {'/'.join(self.cache_path)!r} holds with other content: "
            f"{named}{f' and {more} more' if more > 0 else ''}. Nothing was written "
            f"in the refusing cache. A record id names one row. {remedy}"
        )

    @property
    @override
    def _generated_record_id_column(self) -> str | None:
        """Return the field carried by this cache, or the one its source will write."""
        schema = self._cache_database.get_table_schema(self.cache_path)
        if schema is not None:
            return self._stored_record_id_column(schema)
        source = self._source
        return (
            source._generated_record_id_column
            if isinstance(source, RootSource)
            else None
        )

    def _stored_record_id_column(self, schema: pa.Schema | None = None) -> str | None:
        """Read the generated column's name from the writer's storage field order."""
        if schema is None:
            schema = self._cache_database.get_table_schema(self.cache_path)
        if schema is None:
            return None

        # The source builder appends the generated source/record pair after
        # the input, including any custom system tags. Use the order in the
        # storage schema, never the order of a projected table or the reader's
        # tag roles. The shared prefix identifies the system-tag group only.
        recorded_at_index = schema.get_field_index(SOURCE_RECORDED_AT_COL)
        if recorded_at_index < 0:
            return None
        system_tags = [
            (index, field)
            for index, field in enumerate(schema)
            if index < recorded_at_index
            and field.name.startswith(constants.SYSTEM_TAG_PREFIX)
        ]
        if len(system_tags) < 2:
            return None
        (first_index, first), (second_index, second) = system_tags[-2:]
        if second_index != first_index + 1 or any(
            field.nullable
            or not (
                pa.types.is_string(field.type) or pa.types.is_large_string(field.type)
            )
            for field in (first, second)
        ):
            return None
        prefix = constants.SYSTEM_TAG_RECORD_ID_PREFIX + constants.BLOCK_SEPARATOR
        suffix = second.name.removeprefix(prefix)
        # A source's own pair has exactly one full SHA-256 schema digest.
        # Join and MergeJoin append a pipeline digest and position; Batch and
        # GroupBy append a pipeline digest. Those paths identify upstream rows.
        if re.fullmatch(r"[0-9a-f]{64}", suffix) and (
            first.name,
            second.name,
        ) == arrow_utils.system_tag_column_names(suffix):
            return second.name
        # A reordered write can be recognized only with the declaration's
        # exact generated name. A similarly named custom pair is insufficient.
        if isinstance(self._source, RootSource) and first.name.startswith(prefix):
            expected_source, expected_record = arrow_utils.system_tag_column_names(
                first.name.removeprefix(prefix)
            )
            if (second.name, first.name) == (expected_source, expected_record):
                from orcapod.pipeline.source_consistency import (
                    require_live_source_bindings,
                )

                try:
                    require_live_source_bindings((self,))
                    if expected_record == self._source._generated_record_id_column:
                        return expected_record
                except UnboundSourceError:
                    return None
        return None

    def _require_one_content_per_record_id(
        self, records: pa.Table, id_column: str | None
    ) -> None:
        """Refuse cached rows holding more than one hash for a generated record id."""
        if id_column is None or id_column not in records.column_names:
            return
        contents: dict[str, set[bytes | None]] = {}
        for record_id, record_hash in zip(
            cast("list[str]", records.column(id_column).to_pylist()),
            records.column(self.HASH_COLUMN_NAME).to_pylist(),
            strict=True,
        ):
            contents.setdefault(record_id, set()).add(record_hash)
        conflicting = sorted(
            record_id for record_id, hashes in contents.items() if len(hashes) > 1
        )
        if not conflicting:
            return
        named = ", ".join(conflicting[:_CHANGED_ROWS_NAMED])
        more = len(conflicting) - _CHANGED_ROWS_NAMED
        raise CachedSourceChangedRowError(
            f"CachedSource over {self.source_id!r}: the cache at "
            f"{'/'.join(self.cache_path)!r} holds {len(conflicting)} record "
            f"id{'s' if len(conflicting) != 1 else ''} with more than one content: "
            f"{named}{f' and {more} more' if more > 0 else ''}. No row was presented "
            "and nothing was written. A record id names one row, and this cache was "
            "written outside that rule (by two writers at the same moment, or by "
            "hand): rebuild it from the source in a new cache (another cache_path "
            "or cache database)."
        )

    def _source_modified_time(self) -> datetime | None:
        """The wrapped source's modified time, or ``None`` if it has none."""
        return getattr(self._source, "last_modified", None)

    def _cached_record_hashes(self) -> set[bytes]:
        """The record hashes of the rows cached under the current data context."""
        self._account_for_stale_tables()
        records = self._read_cache_table()
        if records is None:
            return set()
        records = keep_rows_of_data_context(records, self.data_context_key)
        self._require_source_ids(records)
        return {
            h
            for h in records.column(self.HASH_COLUMN_NAME).to_pylist()
            if h is not None
        }

    @override
    def check_for_new_data(self) -> bool:
        """Check the wrapped source; move only if the next read shows new rows (ITL-1102).

        A cold check validates the cache before checking the wrapped source. Once
        the source holds a read result, an unchanged timestamp needs no cache read.
        When the wrapped source's modified time moved since the
        cache last took in its rows (by this check, or by a check made through another
        source that wraps it), its rows are hashed and compared with the rows this
        source presents (recorded when it built its merged rows; before a build, the
        rows already cached: a read of the cache; nothing is written). The cache keeps
        every row it ever held, so rows that were removed from the wrapped source change
        nothing. When this source would present rows it has not (another source sharing
        the cache may already have written them), the merged rows held in memory are
        dropped (the next read writes the new rows to the cache and merges them) and the
        modified time moves. A comparison that raises leaves everything as it was, so
        the next check compares again.

        The invariant this keeps: the modified time moves exactly when the next read
        would present a different set of rows. That read presents the rows cached
        (every row any source sharing the cache wrote, including rows since deleted from
        the wrapped source) and the live rows, so a row another source wrote to a shared
        cache moves this source too, and a row deleted from the wrapped source moves
        nothing.

        The check guarantees nothing for two cached sources that share one cache (the
        same database and ``cache_path``, or the same table): give each cached source
        its own cache. A change missed there means a run does not compute the new rows;
        nothing wrong is stored (ITL-1143).

        Returns:
            ``True`` if this source will present new rows at the next read.

        Raises:
            CachedSourceIdMismatchError: If the cache holds rows of another source id.
            CachedSourceChangedRowError: If the cache holds a conflicting record id.
            SourceSpecMismatchError: If the wrapped source reads through a cycle.
        """
        if not isinstance(self._source, RootSource):
            return False
        # A cold source has no validated read result to reuse.
        if self._presented_hashes is None:
            _ = self._read_cache_table(conflicts_only=True, check_source_ids=True)
        # Checking a nested cache needs its would-be rows, but must leave the
        # delivery for the next consuming read.
        token = _PREPARED_CACHE_READS.set(
            _CacheReadPreparation() if self._can_read_cache_preview() else None
        )
        try:
            _ = self._source.check_for_new_data()
            seen = self._source_modified_time()
            if seen == self._source_seen:
                return False
            live = self._live_records().column(self.HASH_COLUMN_NAME).to_pylist()
        except _AppendPreviewUnavailable:
            # Request a consuming read, which can publish and use real readback.
            self._cached_stream = None
            self._update_modified_time()
            return True
        finally:
            _PREPARED_CACHE_READS.reset(token)
        # The next read presents the cache's rows and the live rows together (the
        # cache keeps every row any source sharing it wrote).
        cached = self._cached_record_hashes()
        presented = (
            self._presented_hashes if self._presented_hashes is not None else cached
        )
        gains = not ({h for h in live if h is not None} | cached) <= presented
        self._source_seen = seen
        if not gains:
            return False
        self._cached_stream = None
        self._update_modified_time()
        return True

    def _read_cache_table(
        self,
        *,
        conflicts_only: bool = False,
        check_source_ids: bool = False,
        check_system_tags: bool = False,
    ) -> pa.Table | None:
        """Read the latest cache snapshot and check the current context for conflicts.

        The full read returns physical rows so callers can also account for other
        data contexts. A head, freshness check or delivery check projects only
        the fields it validates, filtering by data context inside the read.
        A delivery also checks the stored schema and all system-tag fields.
        """
        self._cache_database.refresh_table(self.cache_path)
        if conflicts_only:
            schema = self._cache_database.get_table_schema(self.cache_path)
            if schema is None:
                return None
            self._require_recorded_at(schema)
            id_column = self._stored_record_id_column(schema)
            columns = [id_column] if id_column is not None else []
            if check_system_tags:
                require_supported_nullable_types(schema)
                columns = [
                    name
                    for name in schema.names
                    if name.startswith(constants.SYSTEM_TAG_PREFIX)
                ]
            elif check_source_ids:
                columns.extend(
                    name
                    for name in schema.names
                    if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX)
                )
            if not columns:
                return None
            records = self._cache_database.get_records_with_column_value(
                self.cache_path,
                {constants.DATA_CONTEXT_COL: self.data_context_key},
                record_id_column=self.HASH_COLUMN_NAME,
                columns=columns,
            )
        else:
            records = self._cache_database.get_all_records(
                self.cache_path, record_id_column=self.HASH_COLUMN_NAME
            )
            if records is None:
                return None
            self._require_recorded_at(records.schema)
            id_column = self._stored_record_id_column()

        if records is None:
            return None
        validate_source_table(records, stored_cache=True)
        current_records = (
            records
            if conflicts_only
            else keep_rows_of_data_context(records, self.data_context_key)
        )
        self._require_one_content_per_record_id(current_records, id_column)
        if check_source_ids:
            self._require_source_ids(current_records)
        return records

    def _require_recorded_at(self, schema: pa.Schema) -> None:
        """Refuse a prerelease cache written without its recorded-at column."""
        if SOURCE_RECORDED_AT_COL not in schema.names:
            raise InputValidationError(
                f"CachedSource at {'/'.join(self.cache_path)!r} is missing "
                f"{SOURCE_RECORDED_AT_COL!r}. Rebuild the cache from the source "
                "using a new cache path or database."
            )

    def _read_cached_records(self) -> "pa.Table | None":
        """Read the cached rows written under the current data context.

        Returns:
            The cached rows without the stored-only columns (the record hash,
            ``__recorded_at`` and ``__data_context``), or ``None`` when the cache table
            does not exist.
        """
        records = self._read_cached_records_with_hashes()
        if records is None:
            return None
        return records.drop(self._STORED_ONLY_COLUMNS)

    def _read_cached_records_with_hashes(
        self, *, declared_types: bool = True
    ) -> "pa.Table | None":
        """Read the cached rows written under the current data context, as stored.

        Used by ``get_all_records()`` and the merged stream behind ``as_table()``.
        Rows of another data context stay in the table untouched, and a
        cache at the older layout is not read (ITL-944). Rows whose Arrow types are
        not the source's are refused here (``_require_declared_types``), so no read
        can present them.

        Args:
            declared_types: ``False`` only for the preview of a delivery not yet
                written, whose append may evolve the stored table; the rows read back
                after that write are checked.

        Returns:
            The cached rows with their record hash, ``__recorded_at`` and
            ``__data_context`` columns, or ``None`` when the cache table does not exist.

        Raises:
            InputValidationError: If a cached column reads back as another Arrow type.
        """
        self._account_for_stale_tables()
        records = self._read_cache_table()
        if records is None:
            return None
        stored_rows = records.num_rows
        records = keep_rows_of_data_context(records, self.data_context_key)
        if records.num_rows < stored_rows and not self._skipped_rows_reported:
            self._skipped_rows_reported = True
            report_rows_of_other_data_contexts(
                self._cache_database.base_path + self.cache_path,
                stored_rows - records.num_rows,
            )
        self._require_source_ids(records)
        if declared_types:
            self._require_declared_types(records)
        return records

    def _require_rows_of_this_source(self) -> None:
        """Refuse a cache table holding rows of another source id (ITL-1425).

        Called before the wrapped source's rows are read, so once a cache is found to
        hold another id no row of the wrapped source is read or returned and nothing
        is written. Building the wrapped source
        (``from_config``) may read it before the first check. The cache table is read once per
        source object, until it is found to hold this source's rows; a table not yet
        written holds no other id.

        Raises:
            CachedSourceIdMismatchError: If a stored row names another source id.
        """
        if self._source_ids_checked:
            return
        records = self._read_cache_table()
        if records is None:
            return
        self._require_source_ids(
            keep_rows_of_data_context(records, self.data_context_key)
        )

    def _require_source_ids(self, records: pa.Table) -> None:
        """Refuse cached rows written under another source id than this one (ITL-1425).

        A cache keeps one source's rows. Rows stored under another full source id (the
        same data read by another version of its kind, after a load where the class
        declares a newer ``SOURCE_VERSION``) are not this source's rows: presenting
        them, or adding this source's rows beside them, would mix two sources in one
        table. Nothing is converted or moved.

        Raises:
            CachedSourceIdMismatchError: Naming both ids.
        """
        stored_ids: set[str] = set()
        for name in records.column_names:
            if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX):
                stored_ids.update(
                    value
                    for value in records.column(name).unique().to_pylist()
                    if value is not None
                )
        others = sorted(stored_ids - {self.source_id})
        if others:
            raise CachedSourceIdMismatchError(
                f"CachedSource at {'/'.join(self.cache_path)!r} reads "
                f"{self.source_id!r}, but its cache holds rows of "
                f"{', '.join(repr(i) for i in others)}; no row of the source was read and nothing was written. "
                "The cache must be rebuilt for the new id (another cache_path or "
                "cache database), or the reader's version pinned to the one that "
                "wrote it."
            )
        if stored_ids:
            self._source_ids_checked = True

    def _prepare_delivery(self, pending: list[_PreparedCacheRead]) -> pa.Table | None:
        """Check the live delivery or, for an unavailable source, serve stored rows."""
        checkpoint = len(pending)
        try:
            return self._prepare_ingestion()
        except NotImplementedError:
            del pending[checkpoint:]
            logger.info(
                "Inner source %r cannot provide data; serving from cache only.",
                self._source.source_id,
            )
            return None

    def _preview_stream(
        self, delivery: pa.Table | None, seen: datetime | None
    ) -> ArrowTableStream:
        """Present the cached and newly accepted rows while enclosing caches check them."""
        # With a delivery, the stored rows are not held to the source's declared
        # types here: the append may evolve the table (a new nullable column or struct
        # child), and the rows read back after the write are checked then.
        stored = self._read_cached_records_with_hashes(declared_types=delivery is None)
        rows = stored.drop(self._STORED_ONLY_COLUMNS) if stored is not None else None
        if delivery is not None and self._cache_database.stores_records:
            physical = self._read_cache_table()
            existing = (
                set(physical.column(self.HASH_COLUMN_NAME).to_pylist())
                if physical is not None
                else set()
            )
            # A new hash is stored once, with its last occurrence in the delivery.
            additions = {
                record_hash: i
                for i, record_hash in enumerate(
                    delivery.column(self.HASH_COLUMN_NAME).to_pylist()
                )
                if record_hash not in existing
            }
            if additions:
                new_rows = delivery.take(sorted(additions.values()))
                if stored is None:
                    rows = new_rows.drop([self.HASH_COLUMN_NAME])
                else:
                    preview = self._cache_database.preview_appended_rows(
                        self.cache_path,
                        stored,
                        self._physical_delivery(new_rows),
                        record_id_column=self.HASH_COLUMN_NAME,
                    )
                    if preview is None:
                        raise _AppendPreviewUnavailable(self, delivery, seen)
                    rows = preview.drop(self._STORED_ONLY_COLUMNS)
        return self._stream_over(rows if rows is not None else self._empty_table())

    def _publish_stream(
        self, delivery: pa.Table | None, seen: datetime | None
    ) -> ArrowTableStream:
        """Write a checked delivery and hold the rows read back from the database."""
        if delivery is not None:
            self._write_delivery(delivery, seen)
        stored = self._read_cached_records_with_hashes()
        if stored is None:
            self._presented_hashes = set()
            all_records = self._empty_table()
        else:
            self._presented_hashes = {
                h
                for h in stored.column(self.HASH_COLUMN_NAME).to_pylist()
                if h is not None
            }
            all_records = stored.drop(self._STORED_ONLY_COLUMNS)

        self._cached_stream = self._stream_over(all_records)
        self._update_modified_time()
        return self._cached_stream

    def _stream_over(self, records: pa.Table) -> ArrowTableStream:
        """Present cached-source rows with the source's tag columns and context."""
        # Cached rows are this source's: give them its data context, not the default.
        return source_stream(
            records,
            self.data_context.type_converter,
            tag_columns=self._source.keys()[0],
            data_context=self.data_context,
            data_tags=stream_data_tags(self._source),
        )

    def _require_declared_types(self, records: pa.Table) -> None:
        """Refuse cached rows whose Arrow types are not the source's (ITL-640).

        This source's identity is built from the wrapped source's Arrow types
        (``_compute_arrow_schemas``); a cache store that gives a column back as
        another type (Delta reads a fixed-size list back as a list, ITL-1275) would
        present rows of another schema under that identity, and an empty and a
        filled cache would differ. So nothing is read; nothing is converted. The rule
        is ``schema_utils.stored_type_mismatch``, as for a ``DerivedSource``.

        Raises:
            InputValidationError: Naming the column and both types.
        """
        tag_schema, data_schema = self.arrow_schemas
        mismatch = schema_utils.stored_type_mismatch(
            pa.schema([*tag_schema, *data_schema]),
            records.schema,
            self.data_context.arrow_hasher,
        )
        if mismatch is not None:
            field, stored = mismatch
            raise InputValidationError(
                f"CachedSource over {self._source.source_id!r}: the cached column "
                f"{field.name!r} reads back as {stored.type}, but the source's rows "
                f"have {field.type}; nothing was read."
            )

    def _empty_table(self) -> pa.Table:
        """Build an empty Arrow table matching the source's output schema.

        The wrapped source's zero-row table when it gives one (its Arrow types and
        system-tag columns, as ``head()`` shows them; ITL-912), otherwise one built
        from its Python output schema.
        """
        typed = self._typed_zero_row_table()
        if typed is not None:
            return typed
        tag_schema, data_schema = self._source.output_schema()
        merged = dict(tag_schema)
        merged.update(data_schema)
        type_converter = self.data_context.type_converter
        arrow_schema = type_converter.python_schema_to_arrow_schema(merged)
        require_supported_nullable_types(arrow_schema)
        return pa.Table.from_pylist([], schema=arrow_schema)

    @property
    def is_stale(self) -> bool:
        """True if the wrapped source has been modified since the last build.

        Overrides ``StreamBase.is_stale`` because CachedSource is a RootSource
        (no upstreams/producer) yet still depends on the wrapped ``_source``.
        """
        own_time = self.last_modified
        if own_time is None:
            return True
        src_time = self._source.last_modified
        return src_time is None or src_time > own_time

    def _ensure_stream(self) -> ArrowTableStream:
        """Build the merged stream after every cache reached by the read accepts it."""
        preparation = _PREPARED_CACHE_READS.get()
        if preparation is not None:
            for prepared in preparation.reads:
                if prepared.cache is self:
                    return prepared.stream
        if self._cached_stream is not None and not self.is_stale:
            return self._cached_stream
        seen = self._source_modified_time()
        if preparation is not None:
            pending = preparation.reads
            checkpoint = len(pending)
            delivery = self._prepare_delivery(pending)
            preview = self._preview_stream(delivery, seen)
            pending.append(
                _PreparedCacheRead(
                    self, preview, delivery, seen, len(pending) != checkpoint
                )
            )
            return preview

        preparation = _CacheReadPreparation()
        pending = preparation.reads
        token = _PREPARED_CACHE_READS.set(preparation)
        try:
            while True:
                try:
                    delivery = self._prepare_delivery(pending)
                    break
                except _AppendPreviewUnavailable as deferred:
                    # Publish the dependencies first, then give this append to the
                    # store. The enclosing delivery is checked against real readback.
                    had_pending = len(pending) > preparation.published
                    self._publish_prepared_reads(preparation)
                    accepted = (
                        deferred.cache._prepare_ingestion()
                        if had_pending
                        else deferred.delivery
                    )
                    stream = deferred.cache._publish_stream(accepted, deferred.seen)
                    pending.append(
                        _PreparedCacheRead(
                            deferred.cache, stream, accepted, deferred.seen, False
                        )
                    )
                    preparation.published = len(pending)
                    preparation.publishing = False
            # Publish from the inside out. Prepare replayed deliveries again
            # because they use the database's actual presentation order.
            self._publish_prepared_reads(preparation)
            if pending:
                delivery = self._prepare_ingestion()
            return self._publish_stream(delivery, seen)
        finally:
            _PREPARED_CACHE_READS.reset(token)

    @staticmethod
    def _publish_prepared_reads(preparation: _CacheReadPreparation) -> None:
        """Publish from the inside out, replaying reads that used provisional rows."""
        preparation.publishing = True
        for prepared in preparation.reads[preparation.published :]:
            accepted = (
                prepared.cache._prepare_ingestion()
                if prepared.reads_prepared_cache
                else prepared.delivery
            )
            prepared.stream = prepared.cache._publish_stream(accepted, prepared.seen)
            preparation.published += 1

    def clear_cache(self) -> None:
        """Discard in-memory cached stream (forces rebuild on next access)."""
        self._cached_stream = None

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        return self._ensure_stream().iter_data()

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        return self._ensure_stream().as_table(columns=columns, all_info=all_info)

    def _typed_zero_row_table(self) -> "pa.Table | None":
        """The wrapped source's zero-row table: the cache stores that source's rows.

        See ``typed_zero_row_table``; neither the cache nor the source is read.
        """
        table = typed_zero_row_table(self._source)
        return None if table is None else validate_source_table(table)

    def _schema_requires_io(self, config: ColumnConfig) -> bool:
        """Whether reading the schema with ``config`` would poll: as for the wrapped source."""
        return schema_requires_io(self._source, config)

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first rows without presenting or writing a row of the cache.

        Once the source has been used, its merged stream is in memory and this is a slice
        of it. Before that its rows are not known: they are the cache's earlier rows
        merged with the wrapped source's, and reading them writes the cache. The head
        then has the wrapped source's columns, no rows and ``NOT_COMPUTED`` (or the
        wrapped source's own reason when it has none to give).

        A head with no rows to show agrees with a full read about a cache no read may
        present: it reads the cache table's record ids and record hashes (stored
        values only; nothing is computed, and the wrapped source is not read) and
        refuses a cache holding two contents for one record id.

        Raises:
            CachedSourceChangedRowError: If the cache holds two contents for one
                record id (ITL-1396).
        """
        check_head_size(n)
        if self._cached_stream is not None and not self.is_stale:
            return head_of(
                self._cached_stream.head(n, columns=columns, all_info=all_info), self
            )
        # No row is read, but a cache that a full read refuses is refused here too.
        _ = self._read_cache_table(conflicts_only=True)
        wrapped = head_of(
            self._source.head(0, columns=columns, all_info=all_info), self
        )
        if wrapped.status is not ViewStatus.ROWS:
            return wrapped
        return StreamView.without_rows(
            self,
            ViewStatus.NOT_COMPUTED,
            wrapped.table,
            tag_columns=wrapped.tag_columns,
            note="not read yet; run() reads and updates the cache",
        )

    def get_all_records(
        self,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table | None":
        """Retrieve the cached records that the current Arrow hasher wrote."""
        return self._read_cached_records()


def memoized_polling_content_hash(
    stream: StreamProtocol,
    hasher: SemanticHasherProtocol,
    wrapper_digest: ContentHash | None = None,
) -> ContentHash | None:
    """Read a digest from transparent wrappers around a built-in polling source."""
    from orcapod.core.sources.polling_source import PollingSource

    digest = wrapper_digest
    while type(stream) is CachedSource:
        if digest is None:
            digest = stream._content_hash_cache.get(hasher.hasher_id)
        stream = stream._source
    if type(stream) is not PollingSource:
        return None
    stream._note_provisional_identity_use()
    if digest is None:
        digest = stream._content_hash_cache.get(hasher.hasher_id)
    return digest
