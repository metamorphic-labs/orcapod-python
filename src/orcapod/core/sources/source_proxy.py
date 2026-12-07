"""Proxy source that preserves identity hashes without requiring live data.

A ``SourceProxy`` stands in for a source that cannot be reconstructed from
its serialized config (e.g. an in-memory ``ArrowTableSource`` or ``DictSource``).
It returns the same ``content_hash``, ``pipeline_hash``, ``source_id``, and
``output_schema`` as the original, so downstream hash chains remain
consistent.  Any attempt to iterate or materialize data raises an error
unless a live source has been bound via `bind`.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

from typing_extensions import override

from orcapod.core.output_bindings import identity_lock, invalidate_output_lineage
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.source_ids import parse_source_id
from orcapod.core.sources.stream_builder import validate_source_table
from orcapod.core.streams.base import (
    check_head_size,
    typed_zero_row_table,
)
from orcapod.core.streams.view import (
    StreamView,
    ViewStatus,
    head_of,
)
from orcapod.errors import live_input_cycle_error
from orcapod.protocols.core_protocols import SourceProtocol
from orcapod.types import ColumnConfig, ContentHash, Schema

if TYPE_CHECKING:
    from collections.abc import Iterator

    import pyarrow as pa

    from orcapod.protocols.core_protocols import (
        DataProtocol,
        StreamProtocol,
        TagProtocol,
    )


_modification_path: ContextVar[frozenset[int]] = ContextVar(
    "source_proxy_modification_path", default=frozenset()
)


class SourceProxy(RootSource):
    """A proxy source that preserves identity and optionally delegates.

    When created without a bound source, ``SourceProxy`` returns stored hashes
    and schemas but raises on data access.  A live source can be substituted
    in later via `bind` — if the source's identity matches, all data
    methods delegate to it.

    Args:
        source_id: The original source's canonical ID.
        content_hash_str: The original source's content hash string.
        pipeline_hash_str: The original source's pipeline hash string.
        tag_schema: The original source's tag schema.
        data_schema: The original source's data schema.
        expected_class_name: Class name of the original source (e.g.
            ``"ArrowTableSource"``).  Informational and used for validation
            in `bind`.
        source_config: The original source's serialized config (for to_config).
        label: Optional label.
    """

    def __init__(
        self,
        source_id: str,
        content_hash_str: str,
        pipeline_hash_str: str,
        tag_schema: Schema,
        data_schema: Schema,
        expected_class_name: str | None = None,
        source_config: dict[str, Any] | None = None,
        label: str | None = None,
    ) -> None:
        super().__init__(label=label)
        # The saved source id, kind part included, presented as it was (ITL-1425).
        self._saved_source_id = source_id
        self._content_hash_str = content_hash_str
        self._pipeline_hash_str = pipeline_hash_str
        self._tag_schema = tag_schema
        self._data_schema = data_schema
        self._expected_class_name = expected_class_name
        self._source_config = source_config or {}
        self._delegate: SourceProtocol | None = None

    @property
    @override
    def _cache_tag_copies(self) -> Mapping[str, str]:
        """Read tag copies from the delegate or recover them from saved config."""
        if isinstance(delegate := self._delegate, RootSource):
            from orcapod.pipeline.source_consistency import require_live_source_bindings

            require_live_source_bindings((self,))
            return delegate._cache_tag_copies
        config: Mapping[str, object] = self._source_config
        while config.get("source_type") == "cached":
            inner = config.get("inner_source")
            if not isinstance(inner, dict):
                return {}
            config = cast("Mapping[str, object]", inner)
        if config.get("source_type") != "derived":
            return {}
        return cast("Mapping[str, str]", config.get("tags_as_data") or {})

    @override
    def _foreign_record_id(self, record_ids: pa.ChunkedArray[Any]) -> str | None:
        """Check the bound source's record-ID policy when serving live data."""
        if isinstance(delegate := self._delegate, RootSource):
            from orcapod.pipeline.source_consistency import require_live_source_bindings

            require_live_source_bindings((self,))
            return delegate._foreign_record_id(record_ids)
        return None

    # -------------------------------------------------------------------------
    # Binding a live source
    # -------------------------------------------------------------------------

    @property
    def expected_class_name(self) -> str | None:
        """The class name of the original source this proxy stands in for."""
        return self._expected_class_name

    @property
    def delegate(self) -> SourceProtocol | None:
        """The bound live source, or ``None`` if no source has been bound."""
        return self._delegate

    @property
    def live_source_inputs(self) -> tuple[StreamProtocol, ...]:
        """A bound proxy reads its delegate live."""
        return () if self._delegate is None else (self._delegate,)

    @property
    @override
    def _resolved_key_columns(self) -> tuple[str, ...] | None:
        """The bound source's key columns, or ``None`` while unbound."""
        if isinstance(self._delegate, RootSource):
            return self._delegate._resolved_key_columns
        return None

    @property
    def is_bound(self) -> bool:
        """``True`` if a live source has been bound via `bind`."""
        return self._delegate is not None

    @property
    @override
    def _generated_record_id_column(self) -> str | None:
        """Return the exact field name from the bound source, when available."""
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        require_live_source_bindings((self,))
        delegate = self._delegate
        return (
            delegate._generated_record_id_column
            if isinstance(delegate, RootSource)
            else None
        )

    def bind(self, source: SourceProtocol) -> None:
        """Bind a live source to this proxy, enabling data access.

        The source must match this proxy's identity — same ``source_id``,
        ``content_hash``, ``pipeline_hash``, tag schema keys, and data
        schema keys.  If ``expected_class_name`` is set, the source's class
        name must also match.

        Args:
            source: The live source to bind.

        Raises:
            ValueError: If the source's identity does not match.
        """
        errors: list[str] = []

        if source.source_id != self.source_id:
            errors.append(
                f"source_id mismatch: expected {self.source_id!r}, "
                f"got {source.source_id!r}"
            )

        if source.content_hash().to_string() != self._content_hash_str:
            errors.append(
                f"content_hash mismatch: expected {self._content_hash_str!r}, "
                f"got {source.content_hash().to_string()!r}"
            )

        if source.pipeline_hash().to_string() != self._pipeline_hash_str:
            errors.append(
                f"pipeline_hash mismatch: expected {self._pipeline_hash_str!r}, "
                f"got {source.pipeline_hash().to_string()!r}"
            )

        if (
            self._expected_class_name is not None
            and source.__class__.__name__ != self._expected_class_name
        ):
            errors.append(
                f"class mismatch: expected {self._expected_class_name!r}, "
                f"got {source.__class__.__name__!r}"
            )

        if errors:
            raise ValueError(f"Cannot bind source to SourceProxy: {'; '.join(errors)}")

        self._validate_delegate_schema(source)
        with identity_lock:
            self._delegate = source
            invalidate_output_lineage()
            # Another source's data now stands behind the proxy (ITL-1102).
            self._update_modified_time()

    def unbind(self) -> SourceProtocol | None:
        """Remove and return the bound source, reverting to proxy behavior.

        Returns:
            The previously bound source, or ``None`` if none was bound.
        """
        with identity_lock:
            delegate = self._delegate
            self._delegate = None
            invalidate_output_lineage()
            self._update_modified_time()
            return delegate

    @property
    @override
    def last_modified(self) -> datetime | None:
        """When the proxy's data last changed: its binding or its bound source.

        The later of the time the proxy was last bound or unbound and the bound
        source's own ``last_modified``; a bound source that does not know its time
        makes the proxy's unknown too (``None``). So a bound source that takes in new
        data at a run's check moves the proxy with it (ITL-1102).
        """
        own = self._modified_time
        if self._delegate is None:
            return own
        path = _modification_path.get()
        key = id(self)
        if key in path:
            raise live_input_cycle_error()
        token = _modification_path.set(path | {key})
        try:
            bound = self._delegate.last_modified
        finally:
            _modification_path.reset(token)
        if bound is None or own is None:
            return bound
        return max(own, bound)

    @override
    def snapshot_batch_streams(self) -> "Iterator[StreamProtocol] | None":
        """``None``: a ``SourceProxy`` has no per-batch snapshot read of its own, so a job's
        async route reads it whole (ITL-1347, stage 5a). It answers for itself, never
        by asking what it wraps.
        """
        return None

    @override
    def check_for_new_data(self) -> bool:
        """Check the bound source for new data; an unbound proxy has none (ITL-1102).

        Returns:
            ``True`` if the bound source took in new data.
        """
        if not isinstance(self._delegate, RootSource):
            return False
        return self._delegate.check_for_new_data()

    # -------------------------------------------------------------------------
    # Identity — return stored hashes (always, regardless of delegate)
    # -------------------------------------------------------------------------

    def identity_structure(self) -> Any:
        return ContentHash.from_string(self._content_hash_str)

    @property
    def source_id(self) -> str:
        """The saved source id, kind part included, as the original source had it."""
        return self._saved_source_id

    @property
    def source_name(self) -> str:
        """The name part of the saved source id, read by the one parser.

        Raises:
            ValueError: If the saved id is not a source id (a config that names no
                source gives ``"unknown"``).
        """
        return parse_source_id(self._saved_source_id).name

    def pipeline_identity_structure(self) -> Any:
        return ContentHash.from_string(self._pipeline_hash_str)

    # -------------------------------------------------------------------------
    # Schema — return stored schemas (always, regardless of delegate)
    # -------------------------------------------------------------------------

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        return (self._tag_schema, self._data_schema)

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        return (
            tuple(self._tag_schema.keys()),
            tuple(self._data_schema.keys()),
        )

    # -------------------------------------------------------------------------
    # Data access — delegate if bound, raise otherwise
    # -------------------------------------------------------------------------

    @staticmethod
    def _validate_delegate_schema(delegate: SourceProtocol) -> None:
        """Validate hidden system-tag fields without fetching the delegate's rows."""
        validate_source_table(delegate.head(0, columns={"system_tags": True}).table)

    def _require_delegate(self) -> SourceProtocol:
        """Return the delegate or raise if not bound."""
        if self._delegate is None:
            raise NotImplementedError(
                f"SourceProxy({self.source_id!r}) cannot provide data — "
                f"the original source ({self._expected_class_name or 'unknown'}) "
                f"was not reconstructable from config. "
                f"Use bind() to attach a live source."
            )
        return self._delegate

    def _typed_zero_row_table(self) -> pa.Table | None:
        """The bound delegate's zero-row table; ``None`` while unbound.

        See ``typed_zero_row_table``. An unbound proxy knows only its stored Python
        schema (a known limitation, ITL-912).
        """
        table = typed_zero_row_table(self._delegate)
        return None if table is None else validate_source_table(table)

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        delegate = self._require_delegate()
        self._validate_delegate_schema(delegate)

        def checked_rows() -> Iterator[tuple[TagProtocol, DataProtocol]]:
            for tag, data in delegate.iter_data():
                validate_source_table(tag.as_table(columns={"system_tags": True}))
                yield tag, data

        return checked_rows()

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        delegate = self._require_delegate()
        table = delegate.as_table(columns=columns, all_info=all_info)
        self._validate_delegate_schema(delegate)
        return validate_source_table(table)

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the bound source's head, or no rows when no live source is bound."""
        if self._delegate is not None:
            self._validate_delegate_schema(self._delegate)
            view = self._delegate.head(n, columns=columns, all_info=all_info)
            validate_source_table(view.table)
            return head_of(view, self)
        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        return self._head_without_rows(
            config,
            ViewStatus.UNAVAILABLE,
            note="source not available; bind a live source",
        )

    # -------------------------------------------------------------------------
    # Serialization
    # -------------------------------------------------------------------------

    def to_config(self, db_registry=None) -> dict[str, Any]:
        """Return the original source's config with its save policy applied."""
        from orcapod.pipeline.serialization import source_config_for_resave

        return source_config_for_resave(
            dict(self._source_config), block=f"source proxy {self.source_id!r}"
        )

    @classmethod
    def from_config(cls, config: dict[str, Any], db_registry=None) -> SourceProxy:
        """Not supported — SourceProxy is created by the deserialization pipeline."""
        cls._require_no_saved_system_tags(config)
        raise NotImplementedError(
            "SourceProxy cannot be reconstructed via from_config. "
            "It is created automatically when a source cannot be loaded."
        )
