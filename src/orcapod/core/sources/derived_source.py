from __future__ import annotations

import dataclasses
import html
import json
import re
from collections.abc import Collection, Mapping, Sequence
from contextlib import nullcontext
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

import pyarrow as pa
from typing_extensions import override

from orcapod.contexts.stored import reading_restored_source
from orcapod.core.data_tags import (
    TAG_KIND_METADATA_KEY,
    stored_data_tags,
    stream_data_tags,
    without_tag_kind_marks,
)
from orcapod.core.identity_chains import require_bound_identity_origin
from orcapod.core.output_bindings import (
    binding_checked_rows,
    bindings_changed,
    capture_output_bindings,
    identity_lock,
    output_lineage_version,
    require_current_bindings,
)
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.display_names import SavedSchemaDisplay, node_kind_text
from orcapod.core.sources.provisional import (
    TagsAsDataRoute,
    warn_provisional_source,
    warn_provisional_tags_as_data,
)
from orcapod.core.sources.reload import same_rows
from orcapod.core.sources.source_ids import derived_source_job_path, derived_source_name
from orcapod.core.sources.stream_builder import (
    SourceStreamBuilder,
    normalize_record_id_columns,
    require_supported_nullable_types,
    row_identifiers,
)
from orcapod.core.streams.base import (
    check_head_size,
    schema_requires_io,
    typed_arrow_schemas,
    typed_zero_row_table,
)
from orcapod.core.streams.view import (
    StreamView,
    ViewStatus,
)
from orcapod.databases.delta_arrow_types import ARROW_TYPE_KEY
from orcapod.errors import InputValidationError, RowIdentifierError
from orcapod.logical_types.canonical_form import (
    EXTENSION_METADATA_KEY,
    EXTENSION_NAME_KEY,
)
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, ContentHash, Schema
from orcapod.utils import arrow_utils, schema_utils
from orcapod.utils.provisional import provisional_class_name

if TYPE_CHECKING:
    from collections.abc import Iterator

    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream
    from orcapod.pipeline.stored_source import StoredBindingDependency
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol


DERIVED_ROW_FOLD_LABEL = "derived_row_v1"
"""The fold of a derived row's upstream source and record pairs by column name."""

RECORD_ID_POLICY_LINEAGE_FOLD = "lineage_fold"
"""The identity marker of the default record ids, the upstream lineage fold (ITL-1564).

Every derived source whose record ids are the fold carries it in its content hash, so
a cache kept under that hash (``CachedSource``) never holds rows of another record-id
policy, such as the positional ids of an earlier version. It is a policy name, not a
hash label: a new fold algorithm (a new ``DERIVED_ROW_FOLD_LABEL``) also needs a new
marker.
"""

RECORD_ID_POLICY_POSITION = "position"
"""The identity marker of explicit positional record ids (``record_id_columns=()``)."""


_STORAGE_FIELD_KEYS = frozenset(
    (ARROW_TYPE_KEY, TAG_KIND_METADATA_KEY, EXTENSION_NAME_KEY, EXTENSION_METADATA_KEY)
)


def _with_stored_field_metadata(
    declared: pa.Field[Any], stored: pa.Field[Any]
) -> pa.Field[Any]:
    """Copy user metadata onto compatible fields while keeping declared types."""
    target = declared.type
    source = stored.type
    types = pa.types
    if types.is_struct(target) and types.is_struct(source):
        children = {child.name: child for child in source}
        target = pa.struct(
            [
                _with_stored_field_metadata(child, children[child.name])
                if child.name in children
                else child
                for child in target
            ]
        )
    elif types.is_map(target) and types.is_map(source):
        key = _with_stored_field_metadata(target.key_field, source.key_field)
        item = _with_stored_field_metadata(target.item_field, source.item_field)
        target = pa.map_(key, item, keys_sorted=target.keys_sorted)  # pyright: ignore[reportCallIssue, reportArgumentType]  # Arrow accepts fields for both arguments.
    elif (
        types.is_list(source)
        or types.is_large_list(source)
        or types.is_fixed_size_list(source)
    ):
        if types.is_fixed_size_list(target):
            item = _with_stored_field_metadata(target.value_field, source.value_field)
            target = pa.list_(item, target.list_size)
        elif types.is_large_list(target):
            item = _with_stored_field_metadata(target.value_field, source.value_field)
            target = pa.large_list(item)
        elif types.is_list(target):
            item = _with_stored_field_metadata(target.value_field, source.value_field)
            target = pa.list_(item)

    metadata: dict[bytes | str, bytes | str] = {
        key: value for key, value in (declared.metadata or {}).items()
    }
    for key, value in (stored.metadata or {}).items():
        if key not in _STORAGE_FIELD_KEYS:
            metadata[key] = value
    field = declared.with_type(target)
    return field.with_metadata(metadata) if metadata else field


def read_stored_lineage(
    table: pa.Table, *, rows: pa.UInt64Array | None = None
) -> list[tuple[str, ...]]:
    """Read the complete source and record pairs of each selected origin row.

    Args:
        table: Origin rows with their system-tag columns.
        rows: Optional indices limiting which rows are read after checking the columns.
    """
    if table.num_rows == 0:
        return []
    source_prefix = constants.SYSTEM_TAG_SOURCE_ID_PREFIX + constants.BLOCK_SEPARATOR
    record_prefix = constants.SYSTEM_TAG_RECORD_ID_PREFIX + constants.BLOCK_SEPARATOR
    source_names = {
        name.removeprefix(source_prefix)
        for name in table.column_names
        if name.startswith(source_prefix)
    }
    record_names = {
        name.removeprefix(record_prefix)
        for name in table.column_names
        if name.startswith(record_prefix)
    }
    if not source_names or source_names != record_names:
        missing = [
            *(source_prefix + name for name in sorted(record_names - source_names)),
            *(record_prefix + name for name in sorted(source_names - record_names)),
        ]
        raise RowIdentifierError(
            f"no complete system-tag pair; missing columns {missing or [source_prefix + '<schema>', record_prefix + '<schema>']}"
        )
    names = sorted(record_names)
    if rows is not None:
        table = table.select(
            [
                prefix + name
                for name in names
                for prefix in (source_prefix, record_prefix)
            ]
        ).take(rows)
    columns = [
        (
            record_prefix + name,
            table[source_prefix + name].to_pylist(),
            table[record_prefix + name].to_pylist(),
        )
        for name in names
    ]
    result: list[tuple[str, ...]] = []
    for i in range(table.num_rows):
        lineage: list[str] = []
        for column, source_ids, record_ids in columns:
            source_id, record_id = source_ids[i], record_ids[i]
            if not isinstance(source_id, str) or not isinstance(record_id, str):
                origin_row = i if rows is None else rows[i].as_py()
                raise RowIdentifierError(
                    f"null or non-text system-tag pair for {column!r} in origin row {origin_row}"
                )
            lineage.extend((column, source_id, record_id))
        result.append(tuple(lineage))
    return result


def _most_recent_rows(
    lineages: Sequence[tuple[str, ...]],
    recorded_at: Sequence[datetime],
    result_ids: Sequence[bytes] | None,
) -> tuple[list[int], dict[tuple[str, ...], tuple[int, int]]]:
    """Select the latest stored row per lineage and report the unresolved ties.

    Function rows use their result UUID bytes as the second sort key. Operator
    rows have a recording time but no result UUID.

    Returns:
        The index of the latest row of each lineage, and for each lineage whose
        latest rank is held by two rows, those two rows' indices (the first found
        and the later one).
    """
    winners: dict[tuple[str, ...], int] = {}
    ties: dict[tuple[str, ...], tuple[int, int]] = {}

    def rank(index: int) -> tuple[datetime, bytes]:
        return recorded_at[index], b"" if result_ids is None else result_ids[index]

    for index, lineage in enumerate(lineages):
        prior = winners.get(lineage)
        if prior is None:
            winners[lineage] = index
            continue
        current_rank, prior_rank = rank(index), rank(prior)
        if current_rank > prior_rank:
            winners[lineage] = index
            ties.pop(lineage, None)
        elif current_rank == prior_rank and lineage not in ties:
            ties[lineage] = (prior, index)
    return list(winners.values()), ties


def validate_tags_as_data(
    tags_as_data: Mapping[str, str],
    tag_keys: tuple[str, ...],
    data_keys: tuple[str, ...],
) -> None:
    """Check a ``tags_as_data`` mapping against the columns it copies from.

    The one rule for ``DerivedSource`` and ``SpiralDBTableSource``.

    Args:
        tags_as_data: Maps a tag column to the name of its data copy.
        tag_keys: The user tag columns of the stream copied from.
        data_keys: The data columns of the stream copied from.

    Raises:
        InputValidationError: If a key is not a tag column, or a new
            name is already a column, is used twice, or starts with the prefix
            reserved for system columns.
    """
    schema_utils.require_names_not_system(tags_as_data.values())
    seen: set[str] = set()
    for tag, name in tags_as_data.items():
        if tag not in tag_keys:
            kind = "a data column" if tag in data_keys else "not a column"
            raise InputValidationError(
                f"tags_as_data: {tag!r} is {kind}, not a tag column. "
                f"Tag columns: {list(tag_keys)}."
            )
        if name in tag_keys or name in data_keys:
            raise InputValidationError(
                f"tags_as_data: cannot copy tag {tag!r} to {name!r}, which is "
                "already a column. Choose a new name."
            )
        if name in seen:
            raise InputValidationError(
                f"tags_as_data: the name {name!r} is given to more than one tag. "
                "Each copy needs its own name."
            )
        seen.add(name)


def _user_columns_in_table_order(table: pa.Table, names: Sequence[str]) -> list[str]:
    """The origin's user columns ``names``, in the order ``table`` holds them.

    A derived source presents its origin's tag and data columns as the origin lays
    them out, and removes only provenance and bookkeeping columns (system tags,
    source info, meta and context columns). Tag copies are appended after them.
    """
    wanted = set(names)
    present = [name for name in table.column_names if name in wanted]
    if len(present) != len(wanted):
        # A missing column: selecting the names as given raises naming it.
        return list(dict.fromkeys(names))
    return present


def _field_text(field: "pa.Field[Any]") -> str:
    """The Arrow type of ``field`` with its top-level nullability, for a message."""
    return f"{field.type}{'' if field.nullable else ' not null'}"


class DerivedSource(RootSource):
    """A source whose rows are derived from another source or from a job node.

    Provisional in data context v1, in both forms (ITL-1331, ``PROVISIONAL_SOURCES``):
    its source id and hashes are not frozen and may change in a later release (ITL-1317),
    and so are those of every step downstream of it. Building one, also through
    ``node.stored_source()``, ``from_config`` or a loaded job, issues
    ``ProvisionalHashWarning`` once per process.

    There are two forms.

    **Plain** (``tags_as_data`` not given), created by ``FunctionNode.stored_source()``
    or ``OperatorNode.stored_source()``: a static stream backed by the computed records
    of a DB-backed stream node. It presents the node's own tag and data columns.
    For each input lineage it reads the most recent readable stored record.
    Function ties in recording time use the greater result UUIDv7. Rows that
    still tie are refused, naming the lineage by its fold and both candidate rows: operator rows
    (no result id) of one recording time, and function rows that share both the
    recording time and the result id. Other selection rules are planned.

    **With ``tags_as_data``**: a new root source over any source or job node that
    exposes chosen tag columns of the origin *also* as data columns, under the
    given names. A function pod never sees tags, and an operator never puts new
    content into the data group; a source defines its own tag and data columns, so
    this is where a key (for example a session start time) can also become an
    input to computation. The tags are the origin's tags. The data columns are the
    origin's data columns followed by the copies, in the order of their new names
    (``{"t1": "z1", "t3": "x3"}`` appends ``x3`` before ``z1``), whatever the
    mapping's order (ITL-1271). The origin's columns keep the origin's layout;
    only its provenance and bookkeeping columns are removed. Each copy has
    the tag column's exact Arrow type, nullability and field metadata. The copy
    equals the tag when the source is read; downstream it is plain data.

    Both forms stamp one new system-tag pair and a fresh source-info token
    (``<source id>::<record id>::<column>``) for every data column, including copies.
    By default the record id folds the upstream source/record pairs in column-name
    order. Every key policy requires complete upstream pairs that uniquely identify
    the selected rows. The origin's stored tables keep their own provenance.

    Identity (``tags_as_data`` form):
        - A job node uses the same default id in both forms (ITL-1564).
          A derivation over another source requires a ``source_id`` (ITL-1313).
        - ``content_hash`` follows the rule of every root source (``source_id``,
          ``derived_v1:<name>``, output schema and key columns; no class name,
          ITL-1425) plus the sorted ``tags_as_data`` items,
          since two mappings can give one schema and one explicit ``source_id``.
          The record-id policy is part of the identity: the default lineage
          fold appends ``("record_id_policy", "lineage_fold")`` and explicit
          ``record_id_columns=()`` appends ``("record_id_policy", "position")``;
          key columns are already in the root rule. So a cache kept under the
          content hash never mixes rows of two policies (ITL-1564).
        - ``pipeline_hash`` is schema-only, as for every root source.

    Identity (plain form):
        - ``content_hash`` follows the root source rule: the full source id,
          the Arrow schema identity and the empty key tuple, plus the marker
          ``("record_id_policy", "lineage_fold")`` of its folded record ids. The
          default source id includes the job path and the origin's content hash
          (ITL-1564).
        - ``pipeline_hash`` is schema-only, so plain derived sources with
          identical schemas share the same pipeline DB table.

    If the origin is a job node that has not run yet, the source presents zero
    rows with the correct columns. Once records are available, the source reads them.

    Data-tags (ITL-1019): the source carries the bindings of what it reads,
    in both forms. Over a job node they are the ones the node's stored table states
    (the marker of ``data_tags``), which must be the node's own (a name in
    both halves of its keys); a table that disagrees is refused. Over a source they
    are the source's own. A ``tags_as_data`` copy of a data-tag is a new,
    plain data column. Both forms hash the output schema, in which a data-tag
    appears in both the tag and data halves.

    Args:
        origin: The source or DB-backed job node to derive from.
        source_id: The source's name; its id is ``derived_v1:<name>`` (ITL-1425).
            Required when the origin has no usable job name. Both forms default to
            ``derived_v1:<job path>:<algorithm label>:<hex>``, using the origin's
            job name and content hash.
        tags_as_data: Maps a tag column of the origin to the name of the data
            column that receives a copy of it.

            :::caution[Provisional]
            `tags_as_data` may change or be removed in a later version. Start
            with a data-tag at the source, or start with data and promote it
            to a data-tag if needed.
            :::
        record_id_columns: With ``tags_as_data``, name key columns or pass ``()``
            to use the row's position. The default uses the upstream lineage fold.
        **kwargs: ``label``, ``data_context`` (defaults to the origin's) and
            ``config``, passed to ``RootSource``.

    Raises:
        InputValidationError: If ``tags_as_data`` names a column that is not a tag
            of the origin, or a new name that is already a column, is repeated,
            or is reserved.
        ValueError: If neither an explicit name nor a default is available, or
            ``record_id_columns`` is used without ``tags_as_data``.
        TypeError: If the origin is a source and ``tags_as_data`` is not given.

    Example::

        experiment = DerivedSource(
            SpiralDBTableSource(project, "experiment"),
            tags_as_data={"session_start_datetime": "session_start"},
            source_id="experiment_with_start",
        )
    """

    # The config type key (names the class a saved config is rebuilt with) and
    # the kind in the source id's kind part, for both forms.
    SOURCE_KIND: ClassVar[str] = "derived"
    # The version of this kind's implementation, in the kind part (ITL-1425).
    SOURCE_VERSION: ClassVar[int] = 1
    TABLE_IS_ROWS: ClassVar[bool] = True
    PROVISIONAL = True
    """Provisional in data context v1, both forms (ITL-1331, ``PROVISIONAL_SOURCES``)."""

    REPORTS_WHAT_IT_READS = False
    """It reads the rows stored for its origin (``explain()``, ITL-1402)."""

    @staticmethod
    def _missing_source_id() -> ValueError:
        """The error for a ``tags_as_data`` source built or loaded without a ``source_id``."""
        return ValueError(
            "DerivedSource with tags_as_data over another source needs a source_id: it has no default, "
            "because a default built from a hash of the derivation was of "
            "questionable stability (ITL-1313). Pass source_id='<a name for this "
            "source>'."
        )

    @classmethod
    def require_saved_source_id(cls, config: Mapping[str, Any]) -> None:
        """Validate saved names in ``tags_as_data`` configs (ITL-1313).

        Checks the config and every source config nested in it (under the keys of
        ``serialization.NESTED_SOURCE_CONFIG_KEYS``: a derived source's ``origin``, a
        cached source's ``inner_source``), without rebuilding anything. A job-backed
        config with no embedded ``origin`` may use its default name, recorded as
        ``source_name=None`` and ``source_name_given=False``. ``from_config`` reopens
        the job node from its ``stored_node`` locator when the upstream storage is
        available. Without the locator, the config still passes name validation but
        cannot be rebuilt. ``PipelineJob.load`` checks names before it attempts to
        rebuild its sources.

        Args:
            config: A source config, as ``to_config`` writes it.

        Raises:
            ValueError: If a tag-copy config requires a name and lacks one, or if
                it has the legacy ``source_id`` field without ``source_name``.
        """
        from orcapod.pipeline.serialization import NESTED_SOURCE_CONFIG_KEYS

        if (
            config.get("source_type") == cls.SOURCE_KIND
            and config.get("tags_as_data") is not None
            and config.get("source_name") is None
            and (
                config.get("origin") is not None
                or config.get("source_name_given") is not False
            )
        ):
            # A config saved before ITL-1425 holds a source_id: say so, not that one
            # is missing.
            cls.require_saved_name_fields(dict(config))
            raise cls._missing_source_id()
        for key in NESTED_SOURCE_CONFIG_KEYS:
            nested = config.get(key)
            if isinstance(nested, Mapping):
                cls.require_saved_source_id(nested)

    def __init__(
        self,
        origin: "FunctionJobNode | OperatorJobNode | RootSource",
        source_id: str | None = None,
        tags_as_data: Mapping[str, str] | None = None,
        record_id_columns: str | Collection[str] | None = None,
        **kwargs: Any,
    ) -> None:
        from orcapod.core.nodes.staleness import RunHoldingNode
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        # A direct constructor call can also take a job node. The two stored_source
        # methods explicitly identify their route.
        route: TagsAsDataRoute = kwargs.pop("_tags_as_data_route", "DerivedSource")
        source_only = bool(kwargs.pop("_source_only", False))
        stored_origin = bool(kwargs.pop("_stored_origin", False))
        self._stored_dependencies: tuple[StoredBindingDependency, ...] = kwargs.pop(
            "_stored_dependencies", ()
        )
        detached_origin = source_only or stored_origin
        self._saved_display_schema: SavedSchemaDisplay | None = kwargs.pop(
            "_saved_display_schema", None
        )
        key_columns = normalize_record_id_columns(record_id_columns)
        if tags_as_data is None:
            if isinstance(origin, RootSource):
                raise TypeError(
                    "A DerivedSource over a source needs tags_as_data: the plain "
                    "form reads the stored records of a job node."
                )
            if key_columns is not None:
                raise ValueError(
                    "record_id_columns is only used together with tags_as_data."
                )
        if not detached_origin and isinstance(origin, RunHoldingNode):
            # Constructing a stored-result source can inspect the live node's
            # schema or hash.
            require_live_source_bindings((origin,))
        if source_id is None:
            if isinstance(origin, RootSource) or (
                tags_as_data is not None and not isinstance(origin, RunHoldingNode)
            ):
                raise self._missing_source_id()
            derived_source_job_path(origin.job_name)
        self._tags_as_data: dict[str, str] | None = None
        if tags_as_data is not None:
            # The mapping names a set of copies: they are placed in the order of their
            # new names, so the order it is given in changes nothing (ITL-1271).
            self._tags_as_data = dict(
                sorted(tags_as_data.items(), key=lambda item: item[1])
            )
            tag_keys, data_keys = origin.keys()
            validate_tags_as_data(self._tags_as_data, tag_keys, data_keys)

        kwargs.setdefault("data_context", origin.data_context_key)
        self._explicit_source_id = source_id
        super().__init__(source_id=source_id, **kwargs)
        if self._tags_as_data:
            warn_provisional_tags_as_data(route)
        self._origin = origin
        # The label the origin had when this source was made names its implicit
        # slot: a later compile of the origin's job may relabel the kept node, and a
        # job that captured this source has pinned the slot under this name.
        self._origin_label = origin.label
        self._source_only = source_only
        self._detached_origin = detached_origin
        self._record_id_columns = key_columns
        self._key_columns = key_columns or ()
        self._cached_stream: ArrowTableStream | None = None
        # The source's columns without reading the origin.
        self._zero_row_stream: ArrowTableStream | None = None
        # The origin job node's modified time when its rows were cached: a check reads
        # its stored rows again only after it ran again (ITL-1102).
        self._origin_seen: datetime | None = None
        with identity_lock:
            self._origin_bindings = (
                () if detached_origin else capture_output_bindings(origin)
            )
            self._origin_lineage_version = output_lineage_version()
            self._origin_stored_run_hash = self._stored_origin_run_hash()
            self._origin_stored_writer = self._stored_origin_writer()
        self._origin_rebound = False

    # -------------------------------------------------------------------------
    # Identity
    # -------------------------------------------------------------------------

    @property
    @override
    def source_name(self) -> str:
        """Resolve an automatic name against the current stored-result identity."""
        with identity_lock:
            self._refresh_origin_bindings()
            if self._source_name is None:
                origin = self._origin
                assert not isinstance(origin, RootSource)
                run_hash = self._origin_stored_run_hash
                self._source_name = derived_source_name(
                    origin.job_name,
                    run_hash or origin.content_hash(),
                    # The writer of the rows read: the selected run's, or the
                    # live wiring's (ITL-2237).
                    origin._stored_view_node_hash()  # pyright: ignore[reportPrivateUsage]  # the stored view's writer
                    if run_hash is not None
                    else origin._live_node_hash(),  # pyright: ignore[reportPrivateUsage]  # the live wiring's writer
                )
            return super().source_name

    @override
    def content_hash(self, hasher: SemanticHasherProtocol | None = None) -> ContentHash:
        """Resolve the stored-result identity afresh after its origin is rebound."""
        with identity_lock:
            self._refresh_origin_bindings()
            return super().content_hash(hasher)

    def identity_structure(self) -> Any:
        """Return what the content hash is built from.

        Both forms start with the root source rule: the full source id, Arrow
        schema identity and key columns. The ``tags_as_data`` form appends the
        sorted mapping items so two mappings with the same schema and source id
        can still name different copies (ITL-1000). Both forms then append
        the record-id policy when it is not key columns: the lineage fold
        (the default) or explicit positions, so a cache kept under the content
        hash never holds rows identified by another policy (ITL-1564).

        Returns:
            The identity structure.
        """
        if not self._detached_origin and not isinstance(self._origin, RootSource):
            require_bound_identity_origin(self._origin)
        self._require_origin_bindings()
        identity = super().identity_structure()
        if self._tags_as_data is not None:
            identity = (
                *identity,
                ("tags_as_data", tuple(sorted(self._tags_as_data.items()))),
            )
        if self._record_id_columns is None:
            return (*identity, ("record_id_policy", RECORD_ID_POLICY_LINEAGE_FOLD))
        if self._record_id_columns == ():
            return (*identity, ("record_id_policy", RECORD_ID_POLICY_POSITION))
        return identity

    @override
    def _foreign_record_id(self, record_ids: pa.ChunkedArray[Any]) -> str | None:
        """Find an id whose encoding belongs to a different record-id policy.

        This also works for caches written before the fold, which stored no policy
        metadata. Key identifiers encode their ordered column names as JSON keys.
        """
        for record_id in record_ids.unique().to_pylist():
            if record_id is not None and not self._matches_record_id_policy(record_id):
                return record_id
        return None

    @property
    @override
    def _cache_tag_copies(self) -> Mapping[str, str]:
        """Return the copy mapping used to validate rows at a fixed cache path."""
        return self._tags_as_data or {}

    def _matches_record_id_policy(self, record_id: str) -> bool:
        """Match the encoding of the configured record-id policy."""
        keys = self._record_id_columns
        if keys is None:
            return record_id.startswith(f"{DERIVED_ROW_FOLD_LABEL}:")
        if not keys:
            return re.fullmatch(r"row_(?:0|[1-9][0-9]*)", record_id) is not None
        if not record_id.startswith("{"):
            return False
        try:
            members = tuple(json.loads(record_id))
        except json.JSONDecodeError:
            return False
        # The row builder writes each key column once, in key order.
        return members == tuple(dict.fromkeys(keys))

    @property
    @override
    def _automatic_cache_path_moved_with_policy(self) -> bool:
        """Whether record ids are the lineage fold (the default policy).

        Before the fold, this policy wrote positional ids, so a cache an earlier
        version wrote at the automatic path holds rows of another policy.
        """
        return self._record_id_columns is None

    # -------------------------------------------------------------------------
    # Serialization
    # -------------------------------------------------------------------------

    def to_config(self, db_registry: Any = None) -> dict[str, Any]:
        """Serialize this source to a JSON-compatible dict.

        Embed the origin's own config for a source, or the storage location for
        a job node. A default source ID is recomputed from the origin.
        A read-only view's stored source saves as ``node.stored_source()`` of the normally
        loaded node does, with the dependencies recorded in the saved graph.

        Args:
            db_registry: Optional database registry, forwarded to the origin.

        Returns:
            The config dict, with ``source_type`` ``"derived"``.
        """
        config: dict[str, Any] = {
            "source_type": self.SOURCE_KIND,
            # A copy: a caller that edits the exported config never edits this source.
            "tags_as_data": None
            if self._tags_as_data is None
            else dict(self._tags_as_data),
            "record_id_columns": None
            if self._record_id_columns is None
            else list(self._record_id_columns),
            # The default name is not written: it is recomputed from
            # the origin. ``source_name_given`` says the same, as for every source.
            "source_name": self._explicit_source_id,
            "source_name_given": self._explicit_source_id is not None,
            "source_version": self.SOURCE_VERSION,
        }
        # Every concrete source has to_config; the abstract RootSource does not
        # declare it, so look it up as PipelineJob.save does.
        origin_to_config = getattr(self._origin, "to_config", None)
        if (
            self._tags_as_data is not None
            and isinstance(self._origin, RootSource)
            and origin_to_config is not None
        ):
            config["origin"] = origin_to_config(db_registry=db_registry)
        elif not isinstance(self._origin, RootSource):
            from orcapod.pipeline.stored_source import stored_node_config

            if (
                stored := stored_node_config(
                    self._origin,
                    self._stored_dependencies if self._detached_origin else None,
                )
            ) is not None:
                config["stored_node"] = stored
        config.update(self._identity_config())
        return config

    @classmethod
    def config_for_resave(cls, config: dict[str, Any]) -> dict[str, Any]:
        """Apply the save policy of the retained origin."""
        from orcapod.pipeline.serialization import source_config_for_resave
        from orcapod.pipeline.stored_source import stored_node_config_for_resave

        stored = config.get("stored_node")
        if isinstance(stored, dict):
            config = dict(config)
            saved = stored_node_config_for_resave(cast("dict[str, Any]", stored))
            if saved is None:
                del config["stored_node"]
            else:
                config["stored_node"] = saved

        origin = config.get("origin")
        if not isinstance(origin, dict):
            return config
        return {
            **config,
            "origin": source_config_for_resave(
                cast("dict[str, Any]", origin), block="origin"
            ),
        }

    @classmethod
    def check_saved_config(cls, config: dict[str, Any]) -> None:
        """Validate saved tag-copy names and locators before resolving the origin."""
        if targets := config.get("tags_as_data"):
            schema_utils.require_names_not_system(targets.values())
        if "stored_node" in config:
            from orcapod.pipeline.stored_source import check_saved_stored_node

            check_saved_stored_node(config["stored_node"])

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry: Any = None
    ) -> "DerivedSource":
        """Rebuild a derived source by first rebuilding its origin.

        Args:
            config: Dict as produced by ``to_config()``.
            db_registry: Optional database registry, forwarded to the origin.

        Returns:
            A new ``DerivedSource`` over the rebuilt origin.

        Raises:
            NotImplementedError: If an older config holds no origin or stored node.
            ValueError: If a tag-copy config requires a name and lacks one.
        """
        from orcapod.pipeline.serialization import resolve_source_from_config

        cls._require_no_saved_system_tags(config)
        # Reading a saved DerivedSource is a use of a provisional source, also when its
        # origin (a job node) cannot be rebuilt and the constructor is never reached: a
        # loaded job warns for it as for a rebuilt one (ITL-1331).
        provisional = provisional_class_name(cls)
        if provisional is not None:
            warn_provisional_source(provisional)
        cls.require_saved_source_id(config)
        cls.check_saved_config(config)

        stored = config.get("stored_node")
        dependencies: tuple[StoredBindingDependency, ...] = ()
        if (source_config := config.get("origin")) is not None:
            origin = resolve_source_from_config(source_config, db_registry=db_registry)
        elif stored is not None:
            from orcapod.pipeline.stored_source import resolve_stored_node

            origin, dependencies = resolve_stored_node(stored, db_registry=db_registry)
        else:
            raise NotImplementedError(
                "A DerivedSource over a job node cannot be reconstructed from "
                "this config: it does not contain the node's storage location."
            )
        from_node = source_config is None
        return cls(
            origin,
            source_id=cls.saved_source_name(config),
            tags_as_data=config["tags_as_data"],
            record_id_columns=config.get("record_id_columns"),
            _stored_origin=from_node,
            _stored_dependencies=dependencies,
            _tags_as_data_route="node.stored_source()"
            if from_node
            else "DerivedSource",
        )

    # -------------------------------------------------------------------------
    # Stream interface
    # -------------------------------------------------------------------------

    @override
    def __repr__(self) -> str:
        """Describe a saved job's stored source without reading its rows."""
        schema = self._saved_display_schema
        if schema is None:
            return super().__repr__()
        # The read-only loader only provides display metadata for saved job nodes.
        origin = cast("FunctionJobNode | OperatorJobNode", self._origin)
        name = ".".join(origin.job_name or ())
        header = f"Stored results from job {name!r} · {origin.label!r} ({node_kind_text(origin.node_type)})"
        lines = [header]
        for group, fields in (("Tags", schema.tags), ("Data", schema.data)):
            columns = ", ".join(f"{key}: {text}" for key, text in fields)
            lines.append(f"  {group} ({columns or 'none'})")
        return "\n".join(lines)

    @override
    def __str__(self) -> str:
        """Use the saved source's description when printed."""
        if self._source_only:
            return repr(self)
        return super().__str__()

    @override
    def _display_name(self) -> str:
        """Use the saved node label in the notebook preview."""
        if self._source_only:
            return self._origin.label
        return super()._display_name()

    @override
    def _repr_html_(self) -> str:
        """Show the saved source's metadata alongside its usual head preview."""
        schema = self._saved_display_schema
        if schema is None:
            return super()._repr_html_()
        header = f"<pre>{html.escape(repr(self))}</pre>"
        if schema.has_logical_types:
            return (
                header + "<p>Use .head() to preview stored rows with logical types.</p>"
            )
        return header + super()._repr_html_()

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        self._require_origin_bindings()
        return self._columns_stream().output_schema(columns=columns, all_info=all_info)

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        self._require_origin_bindings()
        return self._columns_stream().keys(columns=columns, all_info=all_info)

    @property
    @override
    def _generated_record_id_column(self) -> str | None:
        """Return the exact name of this derivation's generated record ID field."""
        self._require_origin_bindings()
        return self._columns_stream().generated_record_id_column

    def _columns_stream(self) -> ArrowTableStream:
        """Return the held stream or predict its columns without reading rows."""
        self._refresh_origin_bindings()
        if (cached := self._current_cached_stream()) is not None:
            return cached
        if self._zero_row_stream is None:
            self._zero_row_stream, _ = self._derive_from(self._empty_origin_table())
        return self._zero_row_stream

    def _data_tags(self) -> tuple[str, ...]:
        """Return the data-tags this source presents: its origin's.

        A derived source carries the bindings of what it reads (gap audit Q7). Over a
        job node they are the ones its stored table states, which ``_origin_records``
        checks against the node's keys on every read; over a source, the source's own.
        """
        return stream_data_tags(self._origin)

    @property
    def live_source_inputs(self) -> tuple[StreamProtocol, ...] | None:
        """Expose live origins while treating stored-result job nodes as leaves."""
        from orcapod.core.nodes.source_node import SourceJobNode

        return (
            (self._origin,)
            if isinstance(self._origin, (RootSource, SourceJobNode))
            else None
        )

    @property
    def default_slot_name(self) -> str | None:
        """Name an implicit slot after its result node unless given a source ID.

        The name is the node's label when this source was made, so it stays stable
        when a later compile of the node's job relabels the node (ITL-2122); a new
        ``stored_source()`` takes the current label.
        """
        if self._explicit_source_id is None and self.live_source_inputs is None:
            return self._origin_label
        return None

    @property
    def origin(self) -> FunctionJobNode | OperatorJobNode | RootSource:
        """What this source derives from, read-only (ITL-2267).

        The job node whose stored results it reads (``node.as_source()`` gives the
        node), or the root source whose tags it offers as data (``tags_as_data``): the
        object given at construction, or the one rebuilt when a saved job is loaded.
        After a load, a job-node origin is the node reopened from storage, not the
        writer's live node. Always present. ``stored_result_origin`` and
        ``restored_result_origin`` answer narrower questions for slot binding.
        """
        return self._origin

    @property
    def stored_result_origin(self) -> FunctionJobNode | OperatorJobNode | None:
        """Return the stored-result node for the slot dependency walk."""
        if self._source_only or self.live_source_inputs is not None:
            return None
        return cast("FunctionJobNode | OperatorJobNode", self._origin)

    @property
    def stored_binding_dependencies(self) -> tuple[StoredBindingDependency, ...]:
        """Return saved slot dependencies that the detached reader cannot walk."""
        return self._stored_dependencies

    @property
    def restored_result_origin(self) -> FunctionJobNode | OperatorJobNode | None:
        """Expose a reopened reader's physical storage to slot binding validation.

        A read-only view's result (``_source_only``) is exposed too: it reads the
        same stored run as the loaded node's ``stored_source()``, so it is refused where
        that is. Only its stored identity is read, never its live inputs.
        """
        if isinstance(self._origin, RootSource) or not (
            self._detached_origin or self._source_only
        ):
            return None
        return self._origin

    def _require_origin_bindings(self) -> None:
        """Check the origin before obtaining even cached rows or metadata."""
        from orcapod.pipeline.source_consistency import require_live_source_bindings

        require_live_source_bindings((self,))

    def _stored_origin_run_hash(self) -> "ContentHash | None":
        """Return the stored-view key when the origin tracks a restored run."""
        run_hash = getattr(self._origin, "_stored_run_content_hash", None)
        return run_hash if isinstance(run_hash, ContentHash) else None

    def _stored_origin_writer(self) -> "ContentHash | None":
        """Return the node hash of the rows the origin's stored view reads (ITL-2237).

        Only for an origin that tracks a stored run (``_stored_origin_run_hash``):
        a reopened node's saved run and the run it then commits can share a
        content hash and differ in the node hash that wrote them.
        """
        if self._stored_origin_run_hash() is None:
            return None
        writer = getattr(self._origin, "_stored_view_node_hash", None)
        if writer is None:
            return None
        node_hash = writer()
        return node_hash if isinstance(node_hash, ContentHash) else None

    def _refresh_origin_bindings(self) -> bool:
        """Drop cached rows when the origin's bindings or stored run change.

        The stored run is its content hash and the node hash of its writer: a
        reopened origin that commits a run of another wiring under the same content
        hash reads the new writer's rows, so the default name moves with it.
        """
        if self._detached_origin:
            return False
        if (
            self._origin_lineage_version == output_lineage_version()
            and not bindings_changed(self._origin_bindings)
            and self._origin_stored_run_hash == self._stored_origin_run_hash()
            and self._origin_stored_writer == self._stored_origin_writer()
        ):
            return False
        with identity_lock:
            version = output_lineage_version()
            previous = self._origin_bindings
            run_hash = self._stored_origin_run_hash()
            writer = self._stored_origin_writer()
            same_run = (
                self._origin_stored_run_hash == run_hash
                and self._origin_stored_writer == writer
            )
            if (
                same_run
                and self._origin_lineage_version == version
                and not bindings_changed(previous)
            ):
                return False
            current = capture_output_bindings(self._origin)
            # Another graph may have changed. Keep the cache when this origin
            # still has the same run, slots and binding generations.
            if (
                same_run
                and len(current) == len(previous)
                and all(
                    slot is old_slot and generation == old_generation
                    for (slot, generation), (old_slot, old_generation) in zip(
                        current, previous
                    )
                )
            ):
                self._origin_lineage_version = version
                return False
            self._origin_rebound = True
            self._zero_row_stream = None
            self._arrow_schemas_cache = None
            self._cached_stream = None
            self._origin_seen = None
            self._invalidate_content_hash_cache()
            if self._explicit_source_id is None:
                self._source_name = None
            self._update_modified_time()
            self._origin_bindings = current
            self._origin_lineage_version = version
            self._origin_stored_run_hash = run_hash
            self._origin_stored_writer = writer
            return True

    @property
    @override
    def last_modified(self) -> datetime | None:
        """When this source's rows or its origin's binding last changed."""
        self._refresh_origin_bindings()
        own_time = super().last_modified
        if self._origin_rebound:
            origin_time = self._origin.last_modified
            if origin_time is not None and (own_time is None or origin_time > own_time):
                return origin_time
        return own_time

    def _origin_records(self) -> "pa.Table | None":
        """Return the origin's rows, or ``None`` when a job node has none stored.

        A job node's stored rows state their data-tags with a marker on the
        column (ITL-1019). The derived source presents exactly those: the marker must
        name the tags the node's keys share between tag and data, and is then
        dropped, since in a stream the binding is the shared name.

        Raises:
            InputValidationError: If a job node's stored rows mark other data-tags than the node's keys declare, or carry an invalid marker.
        """
        from orcapod.core.nodes.operator_node import OperatorJobNode

        origin = self._origin
        if isinstance(origin, RootSource):
            return origin.as_table(columns={"system_tags": True})
        try:
            diagnostics = (
                reading_restored_source(origin.label)
                if self._detached_origin and not self._source_only
                else nullcontext()
            )
            with diagnostics:
                if isinstance(origin, OperatorJobNode):
                    records = origin._stored_rows_for_source()  # pyright: ignore[reportPrivateUsage]  # internal stored read for derivation
                else:
                    records = origin.get_all_records(all_info=True)
                if (
                    self._detached_origin
                    and not self._source_only
                    and (records is None or records.num_rows == 0)
                ):
                    # A table that disappeared also reads as no rows: tell it apart
                    # from a readable table with no matching rows.
                    from orcapod.pipeline.stored_source import require_stored_tables

                    require_stored_tables(origin)
        except Warning:
            raise
        except Exception as exc:
            if self._source_only:
                exc.add_note(f"Reading stored results of node {origin.label!r}.")
            elif self._detached_origin:
                from orcapod.pipeline.stored_source import StoredSourceUnavailableError

                reason = (
                    f" ({exc})" if isinstance(exc, StoredSourceUnavailableError) else ""
                )
                raise StoredSourceUnavailableError(
                    f"Could not read stored results of node {origin.label!r}{reason}. "
                    "Rebind the source slot to an available source."
                ) from None
            raise
        if self._source_only and (records is None or records.num_rows == 0):
            raise RuntimeError(
                f"Node {origin.label!r} has no stored results: no matching stored rows"
            )
        if records is None:
            return None
        require_supported_nullable_types(records.schema)
        try:
            stored = stored_data_tags(records.schema)
        except ValueError as exc:
            raise InputValidationError(
                f"DerivedSource over {self._origin.label!r}: {exc}"
            ) from exc
        declared = self._data_tags()
        if set(stored) != set(declared):
            raise InputValidationError(
                f"DerivedSource over {self._origin.label!r}: the stored records mark "
                f"the data-tags {sorted(stored)}, but the node declares "
                f"{sorted(declared)}; nothing was read."
            )
        records = without_tag_kind_marks(records)
        self._require_origin_types(records)
        return records

    def _require_origin_types(self, records: "pa.Table") -> None:
        """Refuse stored rows whose Arrow types are not the origin's (ITL-640).

        This source's identity is built from the origin's Arrow types; a store that
        gave a column back as another type (a fixed-size list read back as a list)
        would present rows of another schema under that identity, so nothing is read.
        A column's top-level nullability is not compared: the stored rows say it.

        Raises:
            InputValidationError: Naming the column and both types.
        """
        # The column's own nullability is the stored rows' (a job saved without its
        # nullability record reads its columns as non-null); every type, and
        # nullability below the top level, must be the origin's.
        mismatch = schema_utils.stored_type_mismatch(
            self._empty_origin_table().schema,
            records.schema,
            self.data_context.arrow_hasher,
        )
        if mismatch is not None:
            field, stored = mismatch
            raise InputValidationError(
                f"DerivedSource over {self._origin.label!r}: the stored column "
                f"{field.name!r} reads back as {_field_text(stored)}, but the "
                f"origin's rows have {_field_text(field)}; nothing was read."
            )

    def _empty_origin_table(self) -> "pa.Table":
        """Return a zero-row table with the origin's tag and data columns.

        The columns have the Arrow types the origin's rows have (its typed zero-row
        table, ITL-912), so this source presents the same types and has the same
        identity before and after rows are stored (ITL-640). Only an origin that
        cannot type itself without rows gives its declared Python schema, converted.
        """
        tag_keys, data_keys = self._origin.keys()
        names = list(dict.fromkeys([*tag_keys, *data_keys]))
        typed = typed_zero_row_table(self._origin)
        if isinstance(typed, pa.Table):
            require_supported_nullable_types(typed.schema)
            return typed.select(_user_columns_in_table_order(typed, names))
        # An origin that cannot type its zero-row table states its Arrow types (a
        # read-only loaded operator, from its saved text), or gives its declared
        # Python schema, converted (``typed_arrow_schemas``).
        tag_arrow, data_arrow = typed_arrow_schemas(self._origin)
        fields = {field.name: field for field in (*tag_arrow, *data_arrow)}
        schema = pa.schema([fields[name] for name in names])
        require_supported_nullable_types(schema)
        return schema.empty_table()

    def _compute_arrow_schemas(self) -> "tuple[pa.Schema, pa.Schema]":
        """Return the declared Arrow schemas with any available stored metadata."""
        table = self._empty_origin_table()
        origin = self._origin
        if self._source_only and not isinstance(origin, RootSource):
            try:
                stored = origin._stored_source_schema()  # pyright: ignore[reportPrivateUsage]  # metadata for stored derivation
                if stored is not None:
                    fields: list[pa.Field[Any]] = []
                    for field in table.schema:
                        if (
                            field.name in stored.names
                            and not schema_utils.stored_type_mismatch(
                                pa.schema([field]),
                                stored,
                                self.data_context.arrow_hasher,
                            )
                        ):
                            field = _with_stored_field_metadata(
                                field, stored.field(field.name)
                            )
                        fields.append(field)
                    table = pa.schema(fields).empty_table()
            except Exception as exc:
                exc.add_note(f"Reading stored schema of node {origin.label!r}.")
                raise
        return self._arrow_schemas_from_origin_table(table)

    @override
    def _schema_identity(self) -> tuple[ContentHash, ContentHash]:
        """Use the saved declaration for a stored source's identity."""
        if self._source_only:
            return schema_utils.arrow_schema_identity(
                *self._arrow_schemas_from_origin_table(self._empty_origin_table()),
                self.data_context,
            )
        return super()._schema_identity()

    def _arrow_schemas_from_origin(
        self, tags: pa.Schema, data: pa.Schema
    ) -> tuple[pa.Schema, pa.Schema]:
        """Apply the tag copies to a live origin's schema for source registration."""
        fields = {field.name: field for field in (*tags, *data)}
        return self._arrow_schemas_from_origin_table(
            pa.schema(fields.values()).empty_table()
        )

    def _arrow_schemas_from_origin_table(
        self, table: pa.Table
    ) -> tuple[pa.Schema, pa.Schema]:
        """Project the derived tag and data schemas from an origin's empty table."""
        schema = table.schema
        tags, data = self._origin.keys()
        copies = [
            schema.field(tag).with_name(name)
            for tag, name in (self._tags_as_data or {}).items()
        ]
        return (
            pa.schema([schema.field(name) for name in tags]),
            pa.schema([*(schema.field(name) for name in data), *copies]),
        )

    def _read_lineage(self, table: pa.Table) -> list[tuple[str, ...]]:
        """Read and validate all origin system-tag pairs."""
        try:
            return read_stored_lineage(table)
        except RowIdentifierError as exc:
            raise RowIdentifierError(
                f"DerivedSource over {self._origin.label!r}: {exc}"
            ) from exc

    def _select_origin_rows(
        self, table: pa.Table
    ) -> tuple[list[int] | None, list[tuple[str, ...]]]:
        """Validate lineage and return selected lineages and any gather indices."""
        from orcapod.core.nodes.function_node import PIPELINE_RECORDED_AT_COL

        node_origin = not isinstance(self._origin, RootSource)
        lineages = self._read_lineage(table)
        if node_origin and len(set(lineages)) < len(lineages):
            recorded_at = cast(
                "list[datetime]", table[PIPELINE_RECORDED_AT_COL].to_pylist()
            )
            result_ids = (
                cast("list[bytes]", table[constants.DATA_RECORD_ID].to_pylist())
                if constants.DATA_RECORD_ID in table.column_names
                else None
            )
            indices, ties = _most_recent_rows(lineages, recorded_at, result_ids)
            if ties:
                raise self._tie_error(ties, recorded_at, result_ids)
            return indices, [lineages[i] for i in indices]
        seen: set[tuple[str, ...]] = set()
        for lineage in lineages:
            if lineage in seen:
                raise RowIdentifierError(
                    f"DerivedSource over {self._origin.label!r}: the origin's rows "
                    "are not uniquely identified by their system tags. "
                    f"Repeated pair {lineage[:3]!r} in lineage {lineage!r}."
                )
            seen.add(lineage)
        return None, lineages

    def _tie_error(
        self,
        ties: Mapping[tuple[str, ...], tuple[int, int]],
        recorded_at: Sequence[datetime],
        result_ids: Sequence[bytes] | None,
    ) -> RowIdentifierError:
        """The refusal of two stored rows of one lineage that tie for the latest.

        Names the first tied lineage by its fold and both candidates by their
        stored row indices, recording times and result ids (if present).

        Args:
            ties: The candidate row indices for each tied lineage.
            recorded_at: The recording time of each stored row.
            result_ids: The stored result IDs, when the origin has them.
        """
        import uuid

        lineage = min(ties)
        lineage_id = arrow_utils.fold_system_tag_values(
            lineage, label=DERIVED_ROW_FOLD_LABEL
        )

        def candidate(index: int) -> str:
            result = (
                ""
                if result_ids is None
                else f", result id {uuid.UUID(bytes=result_ids[index])}"
            )
            return f"stored row {index}, recorded at {recorded_at[index].isoformat()}{result}"

        first, second = ties[lineage]
        if result_ids is None:
            cause = (
                "An operator cache can hold tied rows when one batch already "
                "repeated the same system tags."
            )
        else:
            cause = (
                "One result id was stored for two versions of the lineage with "
                "one recording time, so neither is the most recent."
            )
        return RowIdentifierError(
            f"DerivedSource over {self._origin.label!r}: two stored rows of lineage "
            f"{lineage_id!r} tie for the most recent: ({candidate(first)}) and "
            f"({candidate(second)}). {cause} Nothing was read."
        )

    def _build_derived_stream(self) -> ArrowTableStream:
        """Read the origin and enrich its selected rows without computing it."""
        table = self._origin_records()
        stream, _ = self._derive_from(
            self._empty_origin_table() if table is None else table
        )
        return stream

    def _derive_from(
        self,
        table: pa.Table,
        *,
        limit: int | None = None,
        with_source_info: bool = True,
    ) -> tuple[ArrowTableStream, int]:
        """Give the selected rows this source's system tags and data tokens.

        Args:
            table: The origin rows and their provenance columns.
            limit: Maximum number of rows to enrich after validating lineage and keys.
            with_source_info: Whether to build source-info tokens for the data columns.

        Returns:
            The enriched stream and the total number of selected rows before limiting.
        """
        indices, lineages = self._select_origin_rows(table)
        total_rows = len(lineages)
        tags, data = self._origin.keys()
        table = table.select(_user_columns_in_table_order(table, (*tags, *data)))
        for tag, name in (self._tags_as_data or {}).items():
            table = table.append_column(
                table.schema.field(tag).with_name(name), table.column(tag)
            )
        key_columns = self._record_id_columns
        key_table = None
        if indices is not None:
            if key_columns and limit is not None and limit < total_rows:
                # Validate every winner's key, even outside the preview. Leave
                # missing keys to row_identifiers so it reports the full layout.
                key_table = table
                if set(key_columns).issubset(table.column_names):
                    key_table = table.select(list(dict.fromkeys(key_columns))).take(
                        indices
                    )
            table = table.take(indices[:limit])
        keyed_ids = (
            row_identifiers(table if key_table is None else key_table, key_columns)
            if key_columns
            else None
        )
        if indices is None and limit is not None:
            table = table.slice(0, limit)
        if keyed_ids is not None:
            identifiers = keyed_ids[:limit]
        elif key_columns is None:
            identifiers = [
                arrow_utils.fold_system_tag_values(
                    lineage, label=DERIVED_ROW_FOLD_LABEL
                )
                for lineage in lineages[:limit]
            ]
        else:
            identifiers = row_identifiers(table, ())
        schema_hash = schema_utils.compute_schema_hash(
            *self.arrow_schemas, self.data_context
        )
        stream = SourceStreamBuilder(self.data_context)._attach_provenance(  # pyright: ignore[reportPrivateUsage]  # derived rows already have identifiers
            table,
            tag_columns=tags,
            schema_hash=schema_hash,
            source_id=self.source_id,
            row_identifiers=identifiers,
            data_tags=self._data_tags(),
            with_source_info=with_source_info,
        )
        return stream, total_rows

    def _current_cached_stream(self) -> ArrowTableStream | None:
        """Return cached rows if they reflect the origin's latest run after rebinding."""
        if self._cached_stream is not None and (
            not self._origin_rebound or self._origin.last_modified == self._origin_seen
        ):
            return self._cached_stream
        return None

    def _get_stream(self) -> ArrowTableStream:
        """Read and cache the enriched rows for the current origin binding."""
        self._require_origin_bindings()
        self._note_provisional_identity_use()
        self._refresh_origin_bindings()
        bindings = self._origin_bindings
        if (cached := self._current_cached_stream()) is not None:
            return cached
        seen = self._origin.last_modified
        stream = self._build_derived_stream()
        require_current_bindings(bindings)
        # A restored binding compares each storage read with the rows it last saw.
        # Keep that comparison point even if the table had no matching rows yet.
        keep_empty = self._detached_origin and not self._source_only
        self._cached_stream = (
            stream if keep_empty or stream.as_table().num_rows else None
        )
        self._origin_seen = seen
        return stream

    @override
    def snapshot_batch_streams(self) -> "Iterator[StreamProtocol] | None":
        """``None``: a ``DerivedSource`` has no per-batch snapshot read of its own, so a job's
        async route reads it whole (ITL-1347, stage 5a). It answers for itself, never
        by asking what it wraps.
        """
        return None

    @override
    def check_for_new_data(self) -> bool:
        """Take in the origin's rows if they changed since this source read them.

        Developer, November 14, 2026 (ITL-1102). Over a source, the origin is checked
        first (``check_for_new_data``). Then the origin's rows are read again only when
        its modified time moved since this source last read them: a source origin that
        took in new data, by this check or by a check made through another source over
        it, or a job node that ran again. The rows read are compared with the rows
        held (order matters only when the source uses positional record ids). When
        they differ the source holds the new ones and moves its
        modified time. A read or comparison that raises leaves everything as it was, so
        the next check reads again. A source that holds nothing (it has not read its
        origin yet, or read none of its rows: a job node that had not run) reads the
        origin at its next read; when the origin's time moved, its own time moves too,
        so a node that read no rows from it runs again.

        Returns:
            ``True`` if the source's modified time moved: it holds new rows, or it holds
            none and its origin changed.
        """
        self._require_origin_bindings()
        rebound = self._refresh_origin_bindings()
        if isinstance(self._origin, RootSource):
            _ = self._origin.check_for_new_data()
        seen = self._origin.last_modified
        # A reconnected node has no live producer to report its modified time.
        check_storage = self._detached_origin and not self._source_only
        if seen == self._origin_seen and not (
            check_storage and self._cached_stream is not None
        ):
            return rebound
        if self._cached_stream is None:
            self._origin_seen = seen
            self._update_modified_time()
            return True
        bindings = self._origin_bindings
        stream = self._build_derived_stream()
        require_current_bindings(bindings)
        columns = {"system_tags": True, "source": True}
        unchanged = same_rows(
            self._cached_stream.as_table(columns=columns),
            stream.as_table(columns=columns),
            ordered=self._record_id_columns == (),
        )
        self._origin_seen = seen
        if unchanged:
            return False
        self._cached_stream = (
            stream if check_storage or stream.as_table().num_rows else None
        )
        self._update_modified_time()
        return True

    def _schema_requires_io(self, config: ColumnConfig) -> bool:
        """Whether reading the schema with ``config`` would poll: as for the origin."""
        self._require_origin_bindings()
        return schema_requires_io(self._origin, config)

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first rows of the origin's records, without computing.

        The records are the ones this source already read. Otherwise, an origin source
        gives a preview, without polling or writing a cache, and an origin job node
        gives its stored rows, read now and not kept. An origin job node that has not
        run gives no rows. When the origin holds all its rows, validate them together
        before slicing so a duplicate lineage outside the preview still raises. A
        bounded origin read validates only the rows it read. With ``sort_by_tags`` (or
        ``all_info``), the rows are sorted by tag before slicing (see ``StreamBase.head``).
        """
        check_head_size(n)
        self._require_origin_bindings()
        # A preview is a read of rows: it notes the provisional use (ITL-1331).
        self._note_provisional_identity_use()
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        origin_kind = "held" if isinstance(self._origin, RootSource) else "stored"
        self._refresh_origin_bindings()
        if (cached := self._current_cached_stream()) is not None:
            return cached.head(n, columns=config).for_stream(self, origin=origin_kind)
        limit = None if config.sort_by_tags else n
        with_source_info = bool(config.source or config.content_hash)
        if isinstance(self._origin, RootSource):
            origin_columns = {"system_tags": True}
            origin_head = self._origin.head(n, columns=origin_columns)
            if (
                origin_head.status is ViewStatus.ROWS
                and not origin_head.total_is_estimate
                and origin_head.total_rows is not None
                and origin_head.total_rows > origin_head.table.num_rows
            ):
                # Validate all held lineages even for a short, unsorted head. Keep
                # the origin's order for an explicitly positional record-id policy.
                origin_head = self._origin.head(
                    origin_head.total_rows, columns=origin_columns
                )
            if origin_head.status is not ViewStatus.ROWS:
                if origin_head.table.num_columns == 0:
                    # The origin's columns are not known without polling it.
                    return origin_head.for_stream(self)
                # No rows: this source's own columns (tag copies included), with the
                # origin's status and explanation.
                empty, _ = self._derive_from(origin_head.table.slice(0, 0))
                return dataclasses.replace(
                    StreamView.without_rows(
                        self,
                        origin_head.status,
                        empty.as_table(columns=config),
                        tag_columns=empty.keys(columns=config)[0],
                        note=origin_head.note,
                    ),
                    total_rows=origin_head.total_rows,
                    total_is_estimate=origin_head.total_is_estimate,
                    description=origin_head.description,
                )
            stream, _ = self._derive_from(
                origin_head.table,
                limit=limit,
                with_source_info=with_source_info,
            )
            return dataclasses.replace(
                stream.head(n, columns=config).for_stream(self),
                total_rows=origin_head.total_rows,
                total_is_estimate=origin_head.total_is_estimate,
                origin=origin_head.origin,
                note=origin_head.note,
            )
        records = self._origin_records()
        stream, total_rows = self._derive_from(
            self._empty_origin_table() if records is None else records,
            limit=limit,
            with_source_info=with_source_info,
        )
        if not total_rows:
            return StreamView.without_rows(
                self,
                ViewStatus.NOTHING_STORED,
                stream.as_table(columns=config),
                tag_columns=stream.keys(columns=config)[0],
                note="nothing stored: its origin has not run",
            )
        return dataclasses.replace(
            stream.head(n, columns=config).for_stream(self, origin="stored"),
            total_rows=total_rows,
        )

    @override
    def run(self) -> StreamView:
        """Read the derived source through the stream run interface, when supported."""
        if self._source_only:
            raise RuntimeError("A source-only pipeline job cannot run")
        return super().run()

    def iter_data(self):
        stream = self._get_stream()
        return binding_checked_rows(stream.iter_data(), self._origin_bindings)

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        return self._get_stream().as_table(columns=columns, all_info=all_info)
