from __future__ import annotations


import logging
import re
from contextvars import ContextVar
from datetime import datetime, timezone
from collections.abc import Iterator, Mapping
from typing import Any, ClassVar, TYPE_CHECKING, cast

import pyarrow as pa
from typing_extensions import override

from orcapod import contexts
from orcapod.core.data_tags import stream_data_tags
from orcapod.core.output_bindings import (
    binding_checked_rows,
    bindings_changed,
    capture_output_bindings,
    identity_lock,
    require_current_bindings,
)
from orcapod.config import OrcapodConfig
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.constant_source import Constant
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.core.sources.source_ids import parse_source_id
from orcapod.core.sources.stream_builder import (
    require_supported_nullable_types,
    _source_stream,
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
    require_storable_record_path,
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

from orcapod.semantic_types._schema_conversion import arrow_schema_for_types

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


class _CacheReadRequiresIngestion(Exception):
    """A freshness check reached a cache that needs a consuming read."""


_CHECKING_CACHE_FRESHNESS: ContextVar[bool] = ContextVar(
    "checking_cache_freshness", default=False
)


def _recorded_at_field() -> "pa.Field[pa.DataType]":
    """The ``__recorded_at`` field of a cached-source table: a UTC instant, never null."""
    return pa.field(
        SOURCE_RECORDED_AT_COL, pa.timestamp("us", tz="UTC"), nullable=False
    )


def _constant_cache_error() -> ValueError:
    """The refusal of a cache over a ``Constant`` (ITL-2213)."""
    return ValueError(
        "A Constant cannot be cached: its one row is built from its values, so a cache "
        "has nothing to keep, and a cache shared by two Constants of one name would "
        "present the rows of both. Use the Constant itself."
    )


def _refuse_constant_beneath(source: SourceProtocol) -> None:
    """Refuse a cache over a ``Constant``, also through a proxy, a cache or a slot.

    A cache keeps every row it was ever given under the source's identity, and a
    Constant's identity is its name, not its values: two Constants of one name over one
    cache database would read as two rows (ITL-2213). A Constant has nothing to cache,
    so a cache over one is refused (when in doubt, refuse). Checked at construction
    and again against the live binding before every read or write of the cache (sync,
    async, freshness check, ``head()``), since a proxy or slot can be bound to a
    Constant after the cache was built.

    Raises:
        ValueError: If ``source``, or a live source it reads, is a ``Constant``.
    """
    from orcapod.pipeline.restrictions import streams_beneath

    visited: list[StreamProtocol] = []
    pending: list[StreamProtocol] = [source]
    while pending:
        current = pending.pop()
        if any(current is seen for seen in visited):
            continue
        visited.append(current)
        if isinstance(current, Constant):
            raise _constant_cache_error()
        pending.extend(streams_beneath(current))


def _refuse_saved_constant(config: Mapping[str, Any]) -> None:
    """Refuse a saved cache config over a ``Constant``, also through nested caches.

    Read from the config before the inner source is rebuilt, since a nested cache that
    fails to rebuild is replaced by a ``SourceProxy`` that reads no ``Constant``.

    Raises:
        ValueError: If the saved inner source, or one beneath a saved inner cache, is
            a ``Constant``.
    """
    inner: object = config.get("inner_source")
    while isinstance(inner, Mapping):
        saved = cast("Mapping[str, Any]", inner)
        kind = saved.get("source_type")
        if kind == Constant.SOURCE_KIND:
            raise _constant_cache_error()
        if kind != CachedSource.SOURCE_KIND:
            return
        inner = saved.get("inner_source")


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
            ValueError: If ``source`` is restricted (a condition or a limit), or is
                or reads a ``Constant`` (``_refuse_constant_beneath``).
            UnstorableColumnError: If ``cache_database`` cannot store the cache's
                own columns, as with ``__recorded_at`` on SQLite (ITL-1766).
        """
        from orcapod.pipeline.restrictions import refuse_restricted_cache_input

        refuse_restricted_cache_input(source)
        _refuse_constant_beneath(source)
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
        self._cache_path_given: bool | None = cache_path is not None
        self._cached_stream: ArrowTableStream | None = None
        # The wrapped source's modified time when the cache last took in its rows, or
        # last found it had them all (ITL-1102): a check compares it with the wrapped
        # source's time, not with what the wrapped source's own check returned.
        self._source_seen: datetime | None = self._source_modified_time()
        # The record hashes of the rows the merged stream presents, recorded when it is
        # built; ``None`` before a build. A cache shared with another source can hold
        # rows this source has not presented yet (ITL-1102).
        self._presented_hashes: set[bytes] | None = None
        self._source_bindings = capture_output_bindings(source)
        self._active_cache_path: tuple[str, ...] | None = None
        self._previous_cache_paths: set[tuple[str, ...]] = set()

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
            cache path prefix, the base path (for cache-only loading) and
            whether that path was given (``cache_path_given``) or follows the
            source's content hash.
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
            # Save the base path as the constructor takes it. The table path
            # adds the tag-copy scope when needed, then the layout version.
            "cache_path": list(self._unversioned_cache_path),
            # A legacy automatic path loaded without its live source still has
            # to be recognized as legacy when the source can be rebuilt.
            **(
                {"cache_path_given": self._cache_path_given}
                if self._cache_path_given is not None
                else {}
            ),
            # Note: identity fields (content_hash, pipeline_hash, etc.) intentionally
            # omitted: a cache has its wrapped source's identity, which the inner
            # source's config carries; a proxy for a cache config that cannot be
            # rebuilt takes it from there (serialization._source_proxy_from_config).
        }

    @classmethod
    def config_for_resave(cls, config: dict[str, Any]) -> dict[str, Any]:
        """Apply the save policies of the retained source and cache database."""
        from orcapod.pipeline.serialization import (
            database_config_for_resave,
            source_config_for_resave,
        )

        saved = dict(config)
        inner = config.get("inner_source")
        if isinstance(inner, dict):
            saved["inner_source"] = source_config_for_resave(
                cast("dict[str, Any]", inner), block="inner_source"
            )
        cache = config.get("cache_database")
        if isinstance(cache, dict):
            saved["cache_database"] = database_config_for_resave(
                cast("dict[str, Any]", cache), block="cache_database"
            )
        return saved

    @classmethod
    def check_saved_config(cls, config: dict[str, Any]) -> None:
        """Refuse unsupported saved cache configurations on job load.

        Args:
            config: The saved cached source configuration.

        Raises:
            ValueError: If the cache database has an unsupported SpiralDB config, or
                the saved inner source is a ``Constant`` (ITL-2213).
        """
        from orcapod.pipeline.serialization import spiraldb_saved_config_refusal

        _refuse_saved_constant(config)
        if (
            reason := spiraldb_saved_config_refusal(config.get("cache_database"))
        ) is not None:
            raise ValueError(f"cache_database: {reason}")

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

        The saved cache path is kept, with one exception: a config saved before
        ``cache_path_given`` existed, whose path followed the content hash of a
        ``DerivedSource`` (directly or through another cache) with lineage-fold
        record ids, follows the rebuilt source's content hash, because that
        policy wrote positional ids before the fold. A path matching the saved
        hash is inferred to be automatic. Cache-only sources and a change of
        source id keep the saved path, so the source-id check can refuse rows
        written under the old id. Every other source reads the path it was
        saved with, and a cache there that no longer fits it is refused.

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
            saved_source_identifiers,
        )

        # An invalid saved config cannot fall back to a proxy that replays its cache.
        cls._require_no_saved_system_tags(config)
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
        _refuse_saved_constant(config)
        inner_source = resolve_source_from_config(
            config["inner_source"], fallback_to_proxy=True, db_registry=db_registry
        )

        prefix = tuple(config.get("cache_path_prefix", ()))
        saved_path = tuple(config["cache_path"]) if "cache_path" in config else None
        identities = dict(saved_source_identifiers(config["inner_source"]))
        legacy = "cache_path_given" not in config
        given = config.get("cache_path_given")
        if given is None:
            saved_hash = identities.get("content_hash", "")
            _, separator, digest = saved_hash.partition(":")
            given = saved_path is not None and (
                not separator or saved_path != _automatic_cache_path(prefix, digest)
            )
        live_source = inner_source
        while isinstance(live_source, CachedSource):
            live_source = live_source.cached_source
        # Only a derivation whose record-id policy changed under its automatic path
        # moves to its new path; every other source reads the path it was saved with.
        if (
            legacy
            and not given
            and isinstance(live_source, RootSource)
            and live_source._automatic_cache_path_moved_with_policy
            and identities.get("source_id", inner_source.source_id)
            == inner_source.source_id
        ):
            saved_path = None
        cache = cls(
            source=inner_source,
            cache_database=cache_db,
            cache_path_prefix=prefix,
            cache_path=saved_path,
        )
        cache._cache_path_given = (
            None
            if legacy and not given and isinstance(live_source, SourceProxy)
            else given
        )
        return cache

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
        if type(self) is CachedSource:
            if hasher is None:
                hasher = self.data_context.semantic_hasher
            cached = memoized_polling_content_hash(self, hasher)
            if cached is not None:
                return cached
        with identity_lock:
            self._refresh_source_bindings()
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
    def _foreign_record_id(self, record_ids: pa.ChunkedArray[Any]) -> str | None:
        """Use the policy of the wrapped source whose rows the cache holds."""
        if isinstance(self._source, RootSource):
            return self._source._foreign_record_id(record_ids)
        return None

    @property
    @override
    def _cache_tag_copies(self) -> Mapping[str, str]:
        """Use the tag copies of the source these cached rows represent."""
        if isinstance(self._source, RootSource):
            return self._source._cache_tag_copies
        return {}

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
        """The base path stored in the cache config.

        This path precedes the tag-copy scope and layout components.
        """
        if self._explicit_cache_path is not None:
            return self._explicit_cache_path
        return _automatic_cache_path(
            self._cache_path_prefix, self._source.content_hash().to_hex()
        )

    def _cache_table_base_path(self, path: tuple[str, ...]) -> tuple[str, ...]:
        """Scope a fixed path by its tag-copy mapping before adding the layout."""
        # A loaded automatic cache also has a saved path, but its content hash
        # already distinguishes tag-copy mappings.
        if self._cache_path_given and (copies := self._cache_tag_copies):
            digest = self.data_context.semantic_hasher.hash_object(
                tuple(sorted(copies.items()))
            )
            return (*path, f"tag_copies_{digest.to_hex()}")
        return path

    def _cache_table_path(self, base_path: tuple[str, ...]) -> tuple[str, ...]:
        """Build the stored path from a known or pending base path."""
        return self._cache_table_base_path(base_path) + (SOURCE_DB_SCHEMA_VERSION,)

    @property
    def cache_path(self) -> tuple[str, ...]:
        """Cache table path ending in the layout version.

        An automatic path is scoped to the source's content hash. An explicit
        path adds a component for a nonempty tag-copy mapping.
        """
        return self._cache_table_path(self._unversioned_cache_path)

    def require_storable_cache(self) -> None:
        """Refuse a cache database that cannot store this source's cache table.

        Called by a run before it takes a lease or writes anything
        (``node_run.preflight_run_writes``). The cache table's path is checked on every
        database that declares a path limit (a connector database, whatever its
        backend; ITL-1871); a writable SpiralDB cache is also checked against the
        source's Arrow types when they are known without reading rows. Nothing is read
        or written.

        Raises:
            ValueError: If the cache table's path is deeper than the database allows,
                naming this source.
            UnstorableColumnError: If the database cannot store a column, naming this
                source.
        """
        from orcapod.databases.spiraldb_keyed.write_scope import writable_connectors

        database = self._cache_database
        # As every read of this source does first: a rebound wrapped source sets its
        # earlier cache path aside.
        _ = self._refresh_source_bindings()
        schema_needs_io = schema_requires_io(self._source, ColumnConfig())
        if self._explicit_cache_path is None and schema_needs_io:
            # An unpolled source may have to fetch rows to compute its hash.
            # The hash is one path component regardless of its value.
            path = self._cache_table_path(
                _automatic_cache_path(self._cache_path_prefix, "<pending>")
            )
        else:
            path = self._cache_path_unless_set_aside()
            if path is None:
                # The run serves the live rows and writes no cache table.
                return
        try:
            require_storable_record_path(database, lambda: path)
        except ValueError as exc:
            raise ValueError(f"Cached source {self.label!r}: {exc}") from exc
        if schema_needs_io or not writable_connectors((database,)):
            return
        try:
            for schema in typed_arrow_schemas(self._source):
                require_storable(database, schema)
        except UnstorableColumnError as exc:
            exc.add_context(node_label=self.label)
            raise

    def _account_for_stale_tables(self) -> None:
        """Report, once per source object, cache tables of another layout.

        Without an explicit ``cache_path`` the path holds a hash that can differ between
        builds, so caches of another layout are looked for anywhere under
        ``<cache_path_prefix>/source`` (ITL-954): those are caches of any source stored
        there, and they are reported without a number of rows. With an explicit path,
        list the layouts under its tag-copy scope when present. Older layouts are left
        untouched.
        """
        if self._stale_tables_checked:
            return
        self._stale_tables_checked = True
        account_for_stale_tables(
            find_stale_tables(
                self._cache_database,
                name_path=self._cache_table_base_path(self._explicit_cache_path)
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
    def cache_database(self) -> ArrowDatabaseProtocol:
        """The database this cache keeps its table in, read-only (ITL-2267).

        The database given to ``RootSource.cached(cache_database=...)`` or to the
        constructor; ``cache_path`` is the table's path in it. Always present.
        """
        return self._cache_database

    @property
    def live_source_inputs(self) -> tuple[StreamProtocol, ...]:
        """A cache can read its wrapped source live."""
        return (self._source,)

    def _live_records(self) -> pa.Table:
        """Read the wrapped source's rows, each with its record hash in front.

        Raises if the source cannot provide data (e.g. an unbound ``SourceProxy``),
        or reads under a restriction (a proxy bound to a restricted source after the
        cache was built, ITL-1218): nothing is read or stored then.
        """
        from orcapod.pipeline.restrictions import refuse_restricted_cache_input
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        refuse_restricted_cache_input(self._source)
        _refuse_constant_beneath(self._source)
        require_live_source_bindings((self,))
        require_same_data_context(self._source.data_context_key, self.data_context_key)
        live_table = self._source.as_table(
            columns={"source": True, "system_tags": True, "meta": True}
        )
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

    def _write_delivery(
        self, live_with_hash: pa.Table, seen: datetime | None
    ) -> pa.Table | None:
        """Store an accepted delivery, or serve it live when the path is retired."""
        _refuse_constant_beneath(self._source)
        path = self._cache_path_for_io()
        if path is not None:
            # Refuse the entire delivery before writing if it changes a held row (ITL-1396).
            _ = self._read_cache_table(
                conflicts_only=True, check_system_tags=True, delivery=live_with_hash
            )
            self._account_for_stale_tables()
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
        records = with_data_context(to_store, self.data_context_key)
        if path is not None:
            self._cache_database.add_records(
                path,
                records,
                record_id_column=self.HASH_COLUMN_NAME,
                skip_duplicates=True,
            )
            self._cache_database.flush()
        self._source_seen = seen
        return records if path is None else None

    def _refresh_source_bindings(self) -> bool:
        """Forget the cached view when the wrapped source's binding changes."""
        if not bindings_changed(self._source_bindings):
            return False
        with identity_lock:
            if not bindings_changed(self._source_bindings):
                return False
            self._source_bindings = capture_output_bindings(self._source)
            if self._active_cache_path is not None:
                self._previous_cache_paths.add(self._active_cache_path)
                self._active_cache_path = None
            self._cached_stream = None
            self._presented_hashes = None
            self._source_seen = None
            self._source_ids_checked = False
            self._invalidate_content_hash_cache()
            self._update_modified_time()
            return True

    @property
    @override
    def last_modified(self) -> datetime | None:
        """When the cached view or its binding last changed."""
        self._refresh_source_bindings()
        return super().last_modified

    def _require_no_changed_rows(
        self, live_with_hash: pa.Table, records: pa.Table, stored_id_column: str | None
    ) -> None:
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
        id_column = getattr(self._source, "_generated_record_id_column", None)
        if id_column is not None and id_column not in live_with_hash.column_names:
            return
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
        self._refresh_source_bindings()
        path = self._cache_path_for_io()
        schema = None if path is None else self._cache_database.get_table_schema(path)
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
            path = self._cache_path_for_io()
            schema = (
                None if path is None else self._cache_database.get_table_schema(path)
            )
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

    def _cached_record_hashes(self, delivery: pa.Table) -> set[bytes]:
        """Validate the delivery and get the cached hashes from the same snapshot."""
        records = self._read_cache_table(delivery=delivery)
        self._account_for_stale_tables()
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
    def snapshot_batch_streams(self) -> "Iterator[StreamProtocol] | None":
        """``None``: a ``CachedSource`` has no per-batch snapshot read of its own, so a job's
        async route reads it whole (ITL-1347, stage 5a). It answers for itself, never
        by asking what it wraps.
        """
        return None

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
            CachedSourceChangedRowError: If the cache or delivery conflicts with a stored row.
            SourceSpecMismatchError: If the wrapped source reads through a cycle.
        """
        rebound = self._refresh_source_bindings()
        # A proxy or slot bound to a Constant after this cache was built (ITL-2213).
        _refuse_constant_beneath(self._source)
        if not isinstance(self._source, RootSource):
            return rebound
        # A cold source has no validated read result to reuse.
        if self._presented_hashes is None:
            _ = self._read_cache_table(conflicts_only=True, check_source_ids=True)
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        require_live_source_bindings((self,))
        _ = self._source.check_for_new_data()
        seen = self._source_modified_time()
        if seen == self._source_seen:
            return rebound
        token = _CHECKING_CACHE_FRESHNESS.set(True)
        try:
            delivery = self._live_records()
        except _CacheReadRequiresIngestion:
            self._cached_stream = None
            self._update_modified_time()
            return True
        finally:
            _CHECKING_CACHE_FRESHNESS.reset(token)
        # The next read presents the cache's rows and the live rows together (the
        # cache keeps every row any source sharing it wrote).
        cached = self._cached_record_hashes(delivery)
        live = delivery.column(self.HASH_COLUMN_NAME).to_pylist()
        presented = (
            self._presented_hashes if self._presented_hashes is not None else cached
        )
        gains = not ({h for h in live if h is not None} | cached) <= presented
        self._source_seen = seen
        if not gains:
            return rebound
        self._cached_stream = None
        self._update_modified_time()
        return True

    def _cache_path_unless_set_aside(self) -> tuple[str, ...] | None:
        """The cache path a read or write uses now, or ``None`` when an earlier binding
        of the wrapped source owns it: the live rows are then used and no cache table
        is read or written. Read by ``_cache_path_for_io`` and by the run's preflight
        (``require_storable_cache``), so both decide alike.
        """
        path = self.cache_path
        return None if path in self._previous_cache_paths else path

    def _cache_path_for_io(self) -> tuple[str, ...] | None:
        """Use live rows when a fixed path would mix two bindings in storage.

        Raises:
            ValueError: If the wrapped source now reads a ``Constant`` (a proxy or
                slot bound to one after this cache was built; ITL-2213).
        """
        _refuse_constant_beneath(self._source)
        path = self._cache_path_unless_set_aside()
        if path is None:
            return None
        if self._source_bindings:
            self._active_cache_path = path
        return path

    def _read_cache_table(
        self,
        *,
        conflicts_only: bool = False,
        check_source_ids: bool = False,
        check_system_tags: bool = False,
        preview: bool = False,
        delivery: pa.Table | None = None,
    ) -> pa.Table | None:
        """Read the latest cache snapshot and check the current context for conflicts.

        The full read returns physical rows so callers can also account for other
        data contexts. A head, freshness check or delivery check projects only
        the fields it validates, filtering by data context inside the read.
        When given a hashed delivery, compare it against those same cached rows.
        The projected write check also validates the schema and system-tag fields.

        Raises:
            ValueError: If the wrapped source now reads a ``Constant`` (ITL-2213).
        """
        _refuse_constant_beneath(self._source)
        if preview:
            # A preview does not claim the path for the current binding. In
            # particular an empty fixed path must remain usable after a rebind.
            path = self.cache_path
            if path in self._previous_cache_paths or (
                path == self._active_cache_path
                and bindings_changed(self._source_bindings)
            ):
                return None
        else:
            self._refresh_source_bindings()
            path = self._cache_path_for_io()
            if path is None:
                return None
        self._cache_database.refresh_table(path)
        if conflicts_only:
            schema = self._cache_database.get_table_schema(path)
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
                path,
                {constants.DATA_CONTEXT_COL: self.data_context_key},
                record_id_column=self.HASH_COLUMN_NAME,
                columns=columns,
            )
        else:
            records = self._cache_database.get_all_records(
                path, record_id_column=self.HASH_COLUMN_NAME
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
        if delivery is not None:
            self._require_no_changed_rows(delivery, current_records, id_column)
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

    def _read_cached_records_with_hashes(self) -> "pa.Table | None":
        """Read the cached rows written under the current data context, as stored.

        Used by ``get_all_records()`` and the merged stream behind ``as_table()``.
        Rows of another data context stay in the table untouched, and a
        cache at the older layout is not read (ITL-944). Rows whose Arrow types are
        not the source's are refused here (``_require_declared_types``), so no read
        can present them.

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
        try:
            schema_utils.require_stored_stream_column_names(
                records.column_names, self._STORED_ONLY_COLUMNS
            )
        except InputValidationError as exc:
            location = "/".join(self._cache_database.base_path + self.cache_path)
            raise InputValidationError(
                f"{exc} Stored stream table: {location}"
            ) from exc
        stored_rows = records.num_rows
        records = keep_rows_of_data_context(records, self.data_context_key)
        if records.num_rows < stored_rows and not self._skipped_rows_reported:
            self._skipped_rows_reported = True
            report_rows_of_other_data_contexts(
                self._cache_database.base_path + self.cache_path,
                stored_rows - records.num_rows,
            )
        self._require_source_ids(records)
        self._require_declared_types(records)
        return records

    def _require_rows_of_this_source(self, seen: datetime | None) -> None:
        """Refuse cached rows of another source ID or record-ID policy.

        Called before the wrapped source's rows are read, so once a cache is found to
        hold incompatible IDs no row of the wrapped source is read or returned and
        nothing is written. A fixed path is checked again when the source changes:
        an unbound proxy may have served cached rows before its live policy was available.

        Args:
            seen: The current modification time of the wrapped source, if known.

        Raises:
            CachedSourceIdMismatchError: If a stored row uses a foreign ID or policy.
        """
        if self._source_ids_checked and (
            self._explicit_cache_path is None
            or (seen is not None and seen == self._source_seen)
        ):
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
        if self._explicit_cache_path is not None:
            self._require_record_id_policy(records)
        if stored_ids:
            self._source_ids_checked = True

    def _require_record_id_policy(self, records: pa.Table) -> None:
        """Refuse incompatible record identifiers at a fixed path before ingest."""
        for name in records.column_names:
            if not name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX):
                continue
            foreign = self._foreign_record_id(records.column(name))
            if foreign is not None:
                raise CachedSourceIdMismatchError(
                    f"CachedSource at {'/'.join(self.cache_path)!r} reads "
                    f"{self.source_id!r}, but its cache holds record id {foreign!r} "
                    "from another record-id policy. Use a new cache_path for this source."
                )

    def _build_merged_stream(self) -> ArrowTableStream:
        """Ingest live data and present the rows read back from the database."""
        bindings = self._source_bindings
        seen = self._source_modified_time()
        stored = None
        try:
            self._require_rows_of_this_source(seen)
            delivery = self._live_records()
        except NotImplementedError:
            logger.info(
                "Inner source %r cannot provide data; serving from cache only.",
                self._source.source_id,
            )
        else:
            with identity_lock:
                require_current_bindings(bindings)
                stored = self._write_delivery(delivery, seen)

        if stored is None:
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

        return self._stream_over(all_records)

    def _stream_over(self, records: pa.Table) -> ArrowTableStream:
        """Present cached-source rows with the source's tag columns and context."""
        # Cached rows are this source's: give them its data context, not the default.
        return _source_stream(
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
        arrow_schema = arrow_schema_for_types(type_converter, merged)
        require_supported_nullable_types(arrow_schema)
        return pa.Table.from_pylist([], schema=arrow_schema)

    @property
    def is_stale(self) -> bool:
        """True if the wrapped source has been modified since the last build.

        Overrides ``StreamBase.is_stale`` because CachedSource is a RootSource
        (no upstreams/producer) yet still depends on the wrapped ``_source``.
        """
        return self._source_is_newer_than(self.last_modified)

    def _source_is_newer_than(self, own_time: datetime | None) -> bool:
        """Compare freshness against a captured cache modification time."""
        if own_time is None:
            return True
        src_time = self._source.last_modified
        return src_time is None or src_time > own_time

    def _ensure_stream(self) -> ArrowTableStream:
        """Build the merged stream on first access, or rebuild if source is stale."""
        self._refresh_source_bindings()
        # Repeated against the live binding: a proxy or slot bound to a Constant after
        # this cache was built is refused before anything is read or written (ITL-2213).
        _refuse_constant_beneath(self._source)
        if (
            self._cached_stream is not None
            and not self.is_stale
            and (stream := self._cached_stream) is not None
        ):
            return stream
        if _CHECKING_CACHE_FRESHNESS.get():
            # A consuming read can ingest and use the database's actual readback.
            raise _CacheReadRequiresIngestion
        bindings = self._source_bindings
        stream = self._build_merged_stream()
        require_current_bindings(bindings)
        self._cached_stream = stream
        self._update_modified_time()
        return stream

    def clear_cache(self) -> None:
        """Discard in-memory cached stream (forces rebuild on next access)."""
        self._cached_stream = None

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        stream = self._ensure_stream()
        return binding_checked_rows(stream.iter_data(), self._source_bindings)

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
            ValueError: If the wrapped source now reads a ``Constant`` (ITL-2213).
        """
        check_head_size(n)
        _refuse_constant_beneath(self._source)
        # Check the producing binding without refreshing it or discarding held rows.
        bindings = self._source_bindings
        if (
            (stream := self._cached_stream) is not None
            and not bindings_changed(bindings)
            and not self._source_is_newer_than(super().last_modified)
            and not bindings_changed(bindings)
        ):
            return head_of(stream.head(n, columns=columns, all_info=all_info), self)
        # No row is read, but a cache that a full read refuses is refused here too.
        _ = self._read_cache_table(conflicts_only=True, preview=True)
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
        _refuse_constant_beneath(self._source)
        return self._read_cached_records()


def wraps_polling_source(stream: StreamProtocol) -> bool:
    """Whether ``stream`` is a polling source, or caches one.

    Its identity calls the implementation's ``identity()`` callback (user code).
    Subclasses count too: this decides a refusal, so it errs toward refusing.
    """
    from orcapod.core.sources.polling_source import PollingSource

    while isinstance(stream, CachedSource):
        stream = stream._source
    return isinstance(stream, PollingSource)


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


def _automatic_cache_path(prefix: tuple[str, ...], digest: str) -> tuple[str, ...]:
    """Build the unversioned path for a cache scoped to a source's content hash."""
    return (*prefix, "source", f"node:{digest}")
