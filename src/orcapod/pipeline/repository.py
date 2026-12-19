"""Publish and retrieve versioned snapshots of saved pipeline jobs."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from io import StringIO
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import pyarrow as pa

from orcapod.contexts import get_default_context_key
from orcapod.contexts.stored import (
    account_for_stale_tables,
    find_stale_tables,
    keep_rows_of_data_context,
    with_data_context,
)
from orcapod.databases._pending_commits import PendingCommit, observe_records
from orcapod.core.identity_chains import noting_undefined_identity
from orcapod.databases.spiraldb_keyed.identity import SpiralTableCollisionError
from orcapod.errors import (
    OrcapodDatabaseError,
    SpiralDBWritePermissionError,
    UnboundSourceError,
)
from orcapod.hashing.labelled_hash import canonical_json
from orcapod.core.nodes.source_node import SourceNodeBase
from orcapod.pipeline.graph import saved_slot_name
from orcapod.pipeline.job import PipelineJob
from orcapod.pipeline.serialization import (
    config_without_run_restrictions,
    saved_source_identifiers,
)
from orcapod.pipeline.source_only_job import SourceOnlyPipelineJob
from orcapod.protocols.database_protocols import PublisherIdentityProtocol
from orcapod.system_constants import PIPELINE_REPOSITORY_SCHEMA_VERSION, constants
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


logger = logging.getLogger(__name__)

_TABLE_PATH = ("_pipeline_repository", PIPELINE_REPOSITORY_SCHEMA_VERSION)
_RECORD_ID = "__record_id"
_NAME = "pipeline_name"
_VERSION = "version"
_PUBLISHED_AT = "published_at"
_JOB_HASH = "job_hash"
_DOCUMENT_HASH = "document_hash"
_FUNCTION_NODES = "function_nodes"
_AUTHOR = "author"
_DESCRIPTION = "description"
_SAVED_JOB = "saved_job"
_METADATA_COLUMNS = (
    _NAME,
    _VERSION,
    _PUBLISHED_AT,
    _JOB_HASH,
    _DOCUMENT_HASH,
    _FUNCTION_NODES,
    _AUTHOR,
    _DESCRIPTION,
)
_PUBLICATION_SCHEMA = pa.schema(
    [
        pa.field(_RECORD_ID, pa.large_binary(), nullable=False),
        pa.field(_NAME, pa.large_string(), nullable=False),
        pa.field(_VERSION, pa.int64(), nullable=False),
        pa.field(_PUBLISHED_AT, pa.large_string(), nullable=False),
        pa.field(_JOB_HASH, pa.large_string(), nullable=False),
        pa.field(_DOCUMENT_HASH, pa.large_string(), nullable=False),
        pa.field(_FUNCTION_NODES, pa.large_string(), nullable=False),
        pa.field(_AUTHOR, pa.large_string()),
        pa.field(_DESCRIPTION, pa.large_string()),
        pa.field(_SAVED_JOB, pa.large_string(), nullable=False),
    ]
)

# One publication write (stage, flush and readback) at a time in this process, so
# publishers on several threads never open two write scopes of one SpiralDB dataset
# at once (ITL-2257). Reentrant: a publish may be called from inside another's write.
_publication_write_lock = threading.RLock()


def _new_publication_lock_in_child() -> None:
    """In a forked child: leave the parent's publication lock.

    A thread of the parent may hold it at the fork; that thread does not exist in the
    child, which would wait for it for ever on its first publication.
    """
    global _publication_write_lock
    _publication_write_lock = threading.RLock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_new_publication_lock_in_child)

PIPELINE_IDENTITY_HASH_LABEL = "pipeline_identity_v1"
PIPELINE_DOCUMENT_HASH_LABEL = "pipeline_document_v1"


def _source_slots(document: dict[str, Any]) -> tuple[str, ...]:
    """Read the input names from the saved blueprint, including unbound slots."""
    return tuple(
        sorted(
            saved_slot_name(node)
            for node in document["pipeline"]["nodes"].values()
            if node["node_type"] == "source"
        )
    )


def _source_content(job: PipelineJob, node: SourceNodeBase) -> str | None:
    """Return the content hash of the source bound to a source node, as text.

    A live binding answers for itself. A slot that a loaded job could not
    rebuild answers with the content hash its saved binding records, so a
    loaded job hashes as the job that was saved. Null for a slot that is not
    bound: never bound, or unbound (which discards the saved binding).
    """
    bound = getattr(node, "bound_source", None)
    if bound is not None:
        try:
            return bound.content_hash().to_string()
        except UnboundSourceError:
            return None
    saved = job._unresolved_sources.get(node.name)
    if saved is None:
        return None
    hashes = [
        value
        for kind, value in saved_source_identifiers(saved)
        if kind == "content_hash"
    ]
    return hashes[0] if hashes else None


def _warn_layouts_unchecked(reason: str) -> None:
    """Warn that the repository could not look for tables of another layout."""
    logger.warning(
        "Could not check the pipeline repository for tables of another "
        "layout (%s); reading the current layout only.",
        reason,
    )


def _defined_node_hash(node: Any) -> str | None:
    """Return a node's node hash, or null where identity leaves it undefined.

    A custom operator, and every node below it, has no node hash (ITL-1848);
    its slot names still enter through the source nodes above it. Any other
    ``ValueError`` is raised, as `compiled_graph_key` does.
    """
    with noting_undefined_identity() as undefined:
        try:
            return node.node_hash().to_string()
        except ValueError:
            if not undefined:
                raise
    return None


def _publication_hash(job: PipelineJob) -> ContentHash:
    """Hash the identity chains of every compiled node of the job, in no order.

    Each node enters as `[content, pipeline hash, node hash]`, as labelled
    text, and the nodes are sorted.

    - For a source node the content is the content hash of its bound source;
      for a slot a loaded job could not rebuild, the one its saved binding
      records; null for a slot that is not bound (never bound, or unbound).
    - For any other node the content is null when a source node above it has
      null content, and otherwise the node's content hash.
    - The node hash is null where identity leaves it undefined (a custom
      operator and the nodes below it).

    Every node enters, not only the leaves (developer, ITL-2168): a node fed
    by an unbound slot has no content hash, and the bound nodes above it must
    still contribute theirs. When every slot is bound this is partly redundant
    through the Merkle chains. Node labels, the pipeline name, the
    publication's description and author, database bindings and run state do
    not enter.
    """
    compiled = job._persistent_node_map
    parents: dict[str, list[str]] = {}
    for upstream, downstream in job._graph_edges:
        parents.setdefault(downstream, []).append(upstream)
    sources = {
        key: _source_content(job, node)
        for key, node in compiled.items()
        if isinstance(node, SourceNodeBase)
    }

    def fed_by_an_unbound_slot(key: str) -> bool:
        seen: set[str] = set()
        pending = list(parents.get(key, ()))
        while pending:
            upstream = pending.pop()
            if upstream in seen:
                continue
            seen.add(upstream)
            if upstream in sources and sources[upstream] is None:
                return True
            pending.extend(parents.get(upstream, ()))
        return False

    nodes: list[list[str | None]] = []
    for key, node in compiled.items():
        content: str | None
        if key in sources:
            content = sources[key]
        elif fed_by_an_unbound_slot(key):
            content = None
        else:
            try:
                content = node.content_hash().to_string()
            except UnboundSourceError:
                content = None
        nodes.append(
            [content, node.pipeline_hash().to_string(), _defined_node_hash(node)]
        )
    nodes.sort(key=lambda entry: json.dumps(entry))
    return ContentHash(
        method=PIPELINE_IDENTITY_HASH_LABEL,
        digest=hashlib.sha256(canonical_json(nodes)).digest(),
    )


def _without_run_restrictions(
    saved_text: str, document: dict[str, Any]
) -> tuple[str, dict[str, Any]]:
    """Take the run restrictions out of a saved job's source bindings (ITL-2255).

    Returns the saved text and document unchanged when no binding holds one, so
    an unrestricted job publishes exactly the text ``PipelineJob.save`` writes.
    """
    sources = document["bindings"]["sources"]
    stripped = {
        name: config_without_run_restrictions(config)
        for name, config in sources.items()
    }
    if stripped == sources:
        return saved_text, document
    document = {
        **document,
        "bindings": {**document["bindings"], "sources": stripped},
    }
    # The same encoding as ``PipelineJob._saved_text``.
    return json.dumps(document, indent=2), document


def _validate(validator: Callable[[str], object] | None, document: str) -> None:
    """Give ``document`` to the caller's ``validator``, when one is given (ITL-2267).

    Its return value is ignored; what it raises propagates unchanged.
    """
    if validator is not None:
        _ = validator(document)


def _validate_if_other(
    validator: Callable[[str], object] | None, candidate: str, stored: str
) -> None:
    """Validate ``stored`` too when it is not the candidate the validator passed.

    Publications are told apart by their comparison hash, which leaves out run
    metadata, so the publication ``publish`` returns can be an equivalent one (stored
    earlier, or by another publisher that won the version) whose stored document
    differs from the candidate. Giving that document to the validator as well means
    every publication ``publish`` returns stores a document the validator passed.
    """
    if stored != candidate:
        _validate(validator, stored)


def _document_hash(saved_text: str) -> ContentHash:
    """Hash the saved document in the form publications are compared in.

    The comparable document is the saved job without the Orcapod package
    versions (``orcapod_version`` of the job and of its blueprint), without the
    run's ``run_id``, ``status``, ``unbound_sources`` and ``expected_rows``
    (advisory row counts), and with the blueprint edges sorted. Everything else
    stays: the graph and node labels, the database bindings, the source
    bindings and the nodes' job content hashes. It is stored with each
    publication, so deciding whether to append a version reads metadata only.
    """
    snapshot = json.loads(saved_text)
    snapshot.pop("orcapod_version", None)
    blueprint = dict(snapshot["pipeline"])
    blueprint.pop("orcapod_version", None)
    blueprint["edges"] = sorted(blueprint["edges"])
    run = dict(snapshot["run"])
    for field in ("run_id", "expected_rows", "status", "unbound_sources"):
        run.pop(field, None)
    snapshot.update(pipeline=blueprint, run=run)
    return ContentHash(
        method=PIPELINE_DOCUMENT_HASH_LABEL,
        digest=hashlib.sha256(canonical_json(snapshot)).digest(),
    )


# A publication is told apart by its name, job hash and document hash.
_RetryKey = tuple[tuple[str, ...], str, str]


def _committed(row: dict[str, object]) -> tuple[str, str]:
    """Return a stored row's job hash and document hash."""
    return cast(str, row[_JOB_HASH]), cast(str, row[_DOCUMENT_HASH])


def _name_tuple(name: object) -> tuple[str, ...]:
    """Normalize a name in the same form as `PipelineJob.name`."""
    parts = (name,) if isinstance(name, str) else name
    if (
        not isinstance(parts, tuple)
        or not parts
        or any(not isinstance(part, str) or not part for part in parts)
    ):
        raise ValueError("A pipeline name must have one or more non-empty strings.")
    components = cast(tuple[str, ...], parts)
    for part in components:
        _ = part.encode("utf-8")
    return components


@dataclass(frozen=True)
class PipelinePublication:
    """Metadata for a saved job in a pipeline repository.

    Attributes:
        name: The publication's repository name components.
        version: The publication number for this name, starting at 1.
        published_at: The publication time in UTC.
        job_hash: The labelled identity hash of the job's compiled nodes
            (`pipeline_identity_v1`): what the job computes from which sources.
            Node labels and database bindings do not enter it; they are in the
            saved document, compared through its document hash. The author and
            description are publication metadata and enter neither hash.
        function_nodes: Sorted labels of the saved function nodes.
        source_slots: Sorted names of the saved input source slots.
        author: The supplied author or authenticated identity, if available.
        description: The optional description supplied at publication time.
    """

    name: tuple[str, ...]
    version: int
    published_at: datetime
    job_hash: str
    function_nodes: tuple[str, ...]
    source_slots: tuple[str, ...]
    author: str | None
    description: str | None


class PipelinePublicationConflictError(RuntimeError):
    """Another writer published a different job at the same name and version."""


def _publication_from_row(
    row: dict[str, object], *, source_slots: tuple[str, ...] | None = None
) -> PipelinePublication:
    """Decode a row written with the repository schema."""
    if source_slots is None:
        source_slots = _source_slots(json.loads(cast(str, row[_SAVED_JOB])))
    return PipelinePublication(
        name=tuple(json.loads(cast(str, row[_NAME]))),
        version=cast(int, row[_VERSION]),
        published_at=datetime.fromisoformat(cast(str, row[_PUBLISHED_AT])),
        job_hash=cast(str, row[_JOB_HASH]),
        function_nodes=tuple(json.loads(cast(str, row[_FUNCTION_NODES]))),
        source_slots=source_slots,
        author=cast(str | None, row[_AUTHOR]),
        description=cast(str | None, row[_DESCRIPTION]),
    )


# What decoding a stored publication row (its saved job included) can raise.
_DECODE_ERRORS = (ValueError, KeyError, TypeError, AttributeError, OverflowError)


def _decoded_publication(
    name: tuple[str, ...], version: int, row: pa.Table
) -> PipelinePublication:
    """Decode one stored publication row, naming the publication when it cannot."""
    try:
        return _publication_from_row(row.to_pylist()[0])
    except _DECODE_ERRORS as exc:
        raise _unreadable_publication(name, version) from exc


def _stored_document(name: tuple[str, ...], version: int, row: pa.Table) -> str:
    """The saved job document of one stored publication row, as stored."""
    document = row[_SAVED_JOB][0].as_py()
    if not isinstance(document, str):
        raise _unreadable_publication(name, version)
    return document


def _unreadable_publication(name: tuple[str, ...], version: object) -> RuntimeError:
    """The refusal of a listed publication whose saved job cannot be read."""
    return RuntimeError(
        f"Pipeline {name!r} at version {version} is listed but its saved job "
        "cannot be read."
    )


class PipelineRepository:
    """Store saved jobs in a database, with a version history for each name.

    Each concurrent publisher opens its own repository on the shared store
    (ITL-2257). A publisher that loses the race for a version gets the matching
    stored publication or ``PipelinePublicationConflictError``. Within one process,
    publication writes and their readbacks are serialized. Delta Lake, SQLite and
    PostgreSQL support concurrent publishing across processes. For SpiralDB, every
    publisher's connector must use a shared ``WriteLock`` for that guarantee.
    Without one, publishers in separate processes can lose a version with no error.

    The repository database holds job definitions and publication metadata. A
    loaded job's saved bindings and database overrides determine where its node
    results live.
    """

    def __init__(self, database: ArrowDatabaseProtocol) -> None:
        """Open a repository relative to the supplied database view."""
        self._database: ArrowDatabaseProtocol = database
        self._context_key: str = get_default_context_key()
        # Candidates are keyed by name, job hash and document hash.
        self._retries: dict[_RetryKey, tuple[PipelinePublication, str]] = {}
        # A refused restage can need verification while the accepted candidate
        # remains eligible for another attempt.
        self._refused_versions: dict[_RetryKey, int] = {}
        self._old_layouts_reported: bool = False

    @property
    def database(self) -> ArrowDatabaseProtocol:
        """The database this repository keeps its publications in, as given (ITL-2267)."""
        return self._database

    def _record_id(self, name: tuple[str, ...], version: int) -> bytes:
        """Encode a unique key across data contexts, names and versions."""
        return json.dumps(
            (self._context_key, name, version), separators=(",", ":")
        ).encode("utf-8")

    def _report_old_layouts(self) -> None:
        """Report, once, repository tables of another layout found by name.

        Every read of the repository table (metadata or one publication) calls
        this first, so any first access reports a table of another layout.
        """
        if self._old_layouts_reported:
            return
        self._old_layouts_reported = True
        try:
            found = find_stale_tables(self._database, name_path=_TABLE_PATH[:-1])
        except (OrcapodDatabaseError, SpiralTableCollisionError) as exc:
            # The report is advisory: a store that cannot list the neighbours
            # of this repository's table, or holds a neighbour it refuses (a
            # SpiralDB table whose record names another path), still serves
            # reads. The requested table's own identity is checked when it is
            # read, as before.
            _warn_layouts_unchecked(str(exc))
            return
        if found.unlisted:
            # A store that cannot list at all (TableListingNotSupportedError).
            _warn_layouts_unchecked(found.unlisted[0].reason)
        account_for_stale_tables(
            found, delivers_side_effects=False, current_context=self._context_key
        )

    def _publications(
        self,
        name: tuple[str, ...] | None = None,
        *,
        columns: tuple[str, ...] = _METADATA_COLUMNS,
    ) -> list[dict[str, object]]:
        """Read publication metadata in the current data context."""
        self._report_old_layouts()
        filters = {constants.DATA_CONTEXT_COL: self._context_key}
        if name is not None:
            filters[_NAME] = json.dumps(name, separators=(",", ":"))
        self._database.refresh_table(_TABLE_PATH)
        rows = self._database.get_records_with_column_value(
            _TABLE_PATH,
            filters,
            columns=columns,
            committed_only=True,
        )
        if rows is None:
            return []
        return rows.to_pylist()

    def publish(
        self,
        job: PipelineJob,
        name: str | tuple[str, ...] | None = None,
        author: str | None = None,
        description: str | None = None,
        *,
        keep_restrictions: bool = False,
        validator: Callable[[str], object] | None = None,
    ) -> PipelinePublication:
        """Publish a saved snapshot and return its publication.

        A restriction (``SpiralDBTableSource.where``, ``limit=``, or
        ``PollingSource.where``) only chooses which rows a run reads and is part
        of no identity, so by default the publication saves each source without
        it: runs of one pipeline over different subsets publish one version, and
        the loaded job reads the unrestricted sources. A restriction that defines
        its source (``restriction_defines_source=True``) is always kept.

        A saved document identical to the latest publication's returns that
        publication and preserves its version, timestamp, author and
        description. The job hash is the job's identity alone, so a new version
        can share it with an earlier one when only the saved document differs.
        The returned record becomes ``job.publication``.

        Args:
            job: The compiled job to publish.
            name: Repository name. Defaults to the job's pipeline name.
            author: Publication author. Defaults to the authenticated identity
                when available, or `None`.
            description: Optional free text for the new publication.
            keep_restrictions: Keyword-only. ``True`` publishes the sources with
                the restrictions they read under, as ``PipelineJob.save`` writes
                them; a version of its own when they differ from the latest
                publication's. Default ``False``: every restriction but a
                defining one is left out.
            validator: Keyword-only. Called with the JSON document Orcapod is
                about to store, before anything is written: the job's
                ``to_json()`` with its run restrictions left out unless
                ``keep_restrictions`` (or, when an earlier failed attempt of this
                publish is written again, that attempt's document). That exact
                document is then stored, so a change to the job made after the
                call (a rebind) changes nothing stored. A raise publishes nothing
                and propagates unchanged; the return value is ignored. The
                publication returned can be an equivalent one (publications are
                compared without run metadata): one that already exists, or one
                another publisher stored first at the chosen version. When its
                stored document differs from the candidate, the validator is called
                with that stored document too, before it is returned, so every
                publication returned stores a document the validator passed; a
                raise then refuses the publish (the equivalent publication stays).
                ``None`` (default): no check (ITL-2267).

        Raises:
            PipelinePublicationConflictError: If another writer stored a
                different job at the chosen version.
            SpiralDBWritePermissionError: If SpiralDB refuses the write with a
                response that suggests missing write access.
            ValueError: If the name is empty, the database discards records,
                or the job cannot be saved.
            RuntimeError: If an operation that changes the job was interrupted
                (as ``job.run`` refuses; ITL-2208, ITL-2210); nothing is written
                then.
        """
        publication = self._publish(
            job,
            name,
            author,
            description,
            keep_restrictions=keep_restrictions,
            validator=validator,
        )
        # The job records what it was last published as (ITL-2260). Kept in this
        # one place so that the publish-side record can be dropped on its own.
        job._publication = publication  # pyright: ignore[reportPrivateUsage]  # the record of this publish
        return publication

    def _publish(
        self,
        job: PipelineJob,
        name: str | tuple[str, ...] | None,
        author: str | None,
        description: str | None,
        *,
        keep_restrictions: bool,
        validator: Callable[[str], object] | None,
    ) -> PipelinePublication:
        """Publish a saved snapshot and return its publication (see ``publish``)."""
        job._refuse_if_interrupted("publish")  # pyright: ignore[reportPrivateUsage]  # a marked job may be partly changed (ITL-2208, ITL-2210)
        name = _name_tuple(job.name if name is None else name)
        if not self._database.stores_records:
            raise ValueError("Publishing requires a database that stores records.")
        if keep_restrictions is not False and keep_restrictions is not True:
            raise TypeError(
                f"keep_restrictions must be True or False, got {keep_restrictions!r}"
            )
        saved_text = job._saved_text()
        document = json.loads(saved_text)
        if not keep_restrictions:
            saved_text, document = _without_run_restrictions(saved_text, document)
        job_hash = _publication_hash(job).to_string()
        document_hash = _document_hash(saved_text).to_string()
        latest = self._latest(name, for_publish=True)
        retry_key = (name, job_hash, document_hash)
        if latest is not None and _committed(latest) == (job_hash, document_hash):
            _validate(validator, saved_text)
            self._validate_stored(
                validator, saved_text, name, cast(int, latest[_VERSION])
            )
            _ = self._retries.pop(retry_key, None)
            _ = self._refused_versions.pop(retry_key, None)
            return _publication_from_row(latest, source_slots=_source_slots(document))
        version = 1 if latest is None else cast(int, latest[_VERSION]) + 1
        retry = self._retries.get(retry_key)
        accepted_version = retry[0].version if retry is not None else None
        refused_version = self._refused_versions.get(retry_key)
        for attempted_version in dict.fromkeys((accepted_version, refused_version)):
            if attempted_version is None:
                continue
            rows = self._publication_rows(name, attempted_version)
            if rows is not None and rows.num_rows:
                row = rows.to_pylist()[0]
                committed = _committed(row)
                self._retire_refused_retries(name, {attempted_version: committed})
                if committed == (job_hash, document_hash):
                    _validate(validator, saved_text)
                    _validate_if_other(
                        validator, saved_text, cast(str, row[_SAVED_JOB])
                    )
                    _ = self._retries.pop(retry_key, None)
                    _ = self._refused_versions.pop(retry_key, None)
                    return _publication_from_row(row)
        _ = self._refused_versions.pop(retry_key, None)
        if retry is not None:
            original, original_text = retry
            # The document of the earlier attempt is the one stored again.
            _validate(validator, original_text)
            written, stored = self._write_publication(
                replace(original, version=version), original_text
            )
            _validate_if_other(validator, original_text, stored)
            return written

        function_nodes = tuple(
            sorted(
                node["label"]
                for node in document["pipeline"]["nodes"].values()
                if node["node_type"] in ("function", "side_effect_function")
            )
        )
        if author is None and isinstance(self._database, PublisherIdentityProtocol):
            author = self._database.get_publisher_identity()
        publication = PipelinePublication(
            name=name,
            version=version,
            published_at=datetime.now(timezone.utc),
            job_hash=job_hash,
            function_nodes=function_nodes,
            source_slots=_source_slots(document),
            author=author,
            description=description,
        )
        _validate(validator, saved_text)
        written, stored = self._write_publication(publication, saved_text)
        _validate_if_other(validator, saved_text, stored)
        return written

    def _validate_stored(
        self,
        validator: Callable[[str], object] | None,
        candidate: str,
        name: tuple[str, ...],
        version: int,
    ) -> None:
        """Validate the stored document of an existing equivalent publication.

        Used where ``publish`` returns the latest publication without writing, whose
        metadata row carries no saved document: it is read here, and only when a
        validator is given (see ``_validate_if_other``).

        Raises:
            RuntimeError: If the publication is listed but its document cannot be
                read, so the validator cannot check it.
        """
        if validator is None:
            return
        rows = self._publication_rows(name, version)
        if rows is None or not rows.num_rows:
            # Listed, yet its document cannot be read: it cannot be checked, so it is
            # not returned unchecked.
            raise _unreadable_publication(name, version)
        _validate_if_other(validator, candidate, cast(str, rows[_SAVED_JOB][0].as_py()))

    def _write_publication(
        self, publication: PipelinePublication, saved_text: str
    ) -> tuple[PipelinePublication, str]:
        """Stage one candidate and resolve its outcome from committed storage.

        Returns the committed publication and the document its row stores, read by
        the readback that resolved the write (the candidate's, or an equivalent one
        another publisher stored first at that version).
        """
        with _publication_write_lock:
            return self._write_publication_now(publication, saved_text)

    def _write_publication_now(
        self, publication: PipelinePublication, saved_text: str
    ) -> tuple[PipelinePublication, str]:
        """Write one candidate while holding the process's publication lock."""
        record_id = self._record_id(publication.name, publication.version)
        document_hash = _document_hash(saved_text).to_string()
        retry_key = (publication.name, publication.job_hash, document_hash)
        row = pa.Table.from_pylist(
            [
                {
                    _RECORD_ID: record_id,
                    _NAME: json.dumps(publication.name, separators=(",", ":")),
                    _VERSION: publication.version,
                    _PUBLISHED_AT: publication.published_at.isoformat(
                        timespec="microseconds"
                    ),
                    _JOB_HASH: publication.job_hash,
                    _DOCUMENT_HASH: document_hash,
                    _FUNCTION_NODES: json.dumps(
                        publication.function_nodes, separators=(",", ":")
                    ),
                    _AUTHOR: publication.author,
                    _DESCRIPTION: publication.description,
                    _SAVED_JOB: saved_text,
                }
            ],
            schema=_PUBLICATION_SCHEMA,
        )
        # The candidate is ready immediately. The guard owns any copy still queued
        # when this call exits, so a later flush cannot publish it by accident.
        attempt = PendingCommit(committed=True)
        write_error: Exception | None = None
        accepted = False

        def record_acceptance(
            _key: str, added: set[bytes], _durable: Set[bytes]
        ) -> None:
            nonlocal accepted
            accepted = accepted or record_id in added

        previous_retry = self._retries.get(retry_key)

        def restore_previous_retry() -> None:
            if previous_retry is None:
                _ = self._retries.pop(retry_key, None)
            else:
                self._retries[retry_key] = previous_retry

        with self._database.guard_record(_TABLE_PATH, record_id, attempt):
            self._retries[retry_key] = (publication, saved_text)
            try:
                # The database reports acceptance before an add can auto-flush.
                with observe_records(record_acceptance):
                    self._database.add_records(
                        _TABLE_PATH,
                        with_data_context(row, self._context_key),
                        _RECORD_ID,
                    )
                accepted = True
                self._database.flush_batch(_TABLE_PATH)
            except Exception as exc:
                # A backend can refuse an already committed ID before staging it.
                # Check the committed row before classifying that ValueError.
                if not accepted and not isinstance(exc, ValueError):
                    raise
                write_error = exc
            finally:
                if not accepted:
                    restore_previous_retry()
                attempt.finish(committed=False)

        try:
            self._database.refresh_table(_TABLE_PATH)
            rows = self._publication_rows(publication.name, publication.version)
        except Exception as read_error:
            if isinstance(write_error, SpiralDBWritePermissionError):
                write_error.add_note(
                    f"Publication readback also failed ({type(read_error).__name__})."
                )
                raise write_error
            if write_error is not None:
                if not accepted:
                    self._refused_versions[retry_key] = publication.version
                raise write_error from read_error
            raise
        row = rows.to_pylist()[0] if rows is not None and rows.num_rows else None
        committed = None if row is None else _committed(row)
        matches = committed == (publication.job_hash, document_hash)
        location = f"Pipeline {publication.name!r} at version {publication.version}"
        if row is None:
            if write_error is not None:
                raise write_error
            raise RuntimeError(f"{location} is missing after publication.")
        self._retire_refused_retries(
            publication.name,
            {publication.version: cast(tuple[str, str], committed)},
        )
        if accepted or matches:
            _ = self._retries.pop(retry_key, None)
            _ = self._refused_versions.pop(retry_key, None)
        if not matches:
            raise PipelinePublicationConflictError(
                f"{location} was written by another publisher. Publish again to retry."
            )
        return _publication_from_row(row), cast(str, row[_SAVED_JOB])

    def _retire_refused_retries(
        self,
        name: tuple[str, ...],
        committed: Mapping[int, tuple[str, str]],
    ) -> None:
        """Discard verification entries disproved by committed versions.

        A committed version is given by its job hash and document hash.
        """
        obsolete = [
            key
            for key, version in list(self._refused_versions.items())
            if key[0] == name and version in committed and committed[version] != key[1:]
        ]
        for key in obsolete:
            _ = self._refused_versions.pop(key, None)

    def _publication_rows(self, name: tuple[str, ...], version: int) -> pa.Table | None:
        self._report_old_layouts()
        rows = self._database.get_record_by_id(
            _TABLE_PATH, self._record_id(name, version), committed_only=True
        )
        return (
            None if rows is None else keep_rows_of_data_context(rows, self._context_key)
        )

    def list_pipelines(
        self, *, prefix: str | tuple[str, ...] = ()
    ) -> list[PipelinePublication]:
        """Return latest publications matching a name-component prefix, sorted by name.

        The latest matching versions are chosen from the metadata alone; only their
        saved jobs are then read, by record id, to list their source slots.
        """
        leading = _name_tuple(prefix) if prefix != () else ()
        latest: dict[tuple[str, ...], int] = {}
        for row in self._publications():
            name = tuple(json.loads(cast(str, row[_NAME])))
            if name[: len(leading)] != leading:
                continue
            version = cast(int, row[_VERSION])
            if version > latest.get(name, 0):
                latest[name] = version
        publications: list[PipelinePublication] = []
        for name in sorted(latest):
            try:
                rows = self._publication_rows(name, latest[name])
            except Warning:
                raise
            except Exception as exc:
                # A backend failure on this publication's payload: name it.
                raise _unreadable_publication(name, latest[name]) from exc
            failure: Exception | None = None
            if rows is not None and rows.num_rows:
                try:
                    publications.append(_publication_from_row(rows.to_pylist()[0]))
                    continue
                except _DECODE_ERRORS as exc:
                    failure = exc
            raise _unreadable_publication(name, latest[name]) from failure
        return publications

    def list_versions(self, name: str | tuple[str, ...]) -> list[PipelinePublication]:
        """Return publications for the name, sorted by version, or an empty list."""
        name = _name_tuple(name)
        publications: list[PipelinePublication] = []
        for row in self._publications(name, columns=(*_METADATA_COLUMNS, _SAVED_JOB)):
            try:
                publications.append(_publication_from_row(row))
            except _DECODE_ERRORS as exc:
                raise _unreadable_publication(name, row[_VERSION]) from exc
        return sorted(publications, key=lambda row: row.version)

    def _latest(
        self, name: tuple[str, ...], *, for_publish: bool = False
    ) -> dict[str, object] | None:
        """Read the highest version and reconcile verification entries on publish."""
        publications = self._publications(name)
        if for_publish and self._refused_versions:
            self._retire_refused_retries(
                name,
                {cast(int, row[_VERSION]): _committed(row) for row in publications},
            )
        return max(publications, key=lambda row: cast(int, row[_VERSION]), default=None)

    @overload
    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: Literal[False] = False,
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        validator: Callable[[str], object] | None = None,
    ) -> PipelineJob: ...

    @overload
    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: Literal[True],
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        validator: Callable[[str], object] | None = None,
    ) -> SourceOnlyPipelineJob: ...

    @overload
    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: bool,
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        validator: Callable[[str], object] | None = None,
    ) -> PipelineJob | SourceOnlyPipelineJob: ...

    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: bool = False,
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        validator: Callable[[str], object] | None = None,
    ) -> PipelineJob | SourceOnlyPipelineJob:
        """Load a published job with the same rules as `PipelineJob.load`.

        An omitted keyed SpiralDB binding can reuse the repository database when
        its saved identity identifies the same database and table scope.
        This applies independently to the job and separate result databases.

        Args:
            name: Pipeline name as a string or tuple of name components.
            ver: Publication to load. Defaults to the latest version.
            read_only: Open the provisional view of configured sources and
                stored function results. Configured sources open when requested.
                Function results in a saved separate database require a live
                handle, either an explicit ``result_database`` or a matching
                keyed SpiralDB repository database.
            database: Optional override for the job's database binding.
            result_database: Optional override for the job's result database binding.
            validator: Keyword-only. Called with the publication's stored JSON
                document before any source or database is rebuilt; that exact
                document is then loaded. A raise loads nothing and propagates
                unchanged; the return value is ignored. ``None`` (default): no
                check (ITL-2267).

        Returns:
            A `PipelineJob` by default, or a `SourceOnlyPipelineJob` when
            `read_only=True`. Its ``publication`` is the loaded publication's
            record, or ``None`` (with a logged warning) when that record cannot
            be read: the job itself still loads.

        Raises:
            KeyError: If the name or requested version has no publication.
            ValueError: If the name or version is invalid, or the job cannot be loaded.
            RuntimeError: If the stored document cannot be read.
        """
        name, ver, row = self._publication_row(name, ver)
        document = _stored_document(name, ver, row)
        _validate(validator, document)
        try:
            job = PipelineJob._load_saved_job(
                StringIO(document),
                database=database,
                result_database=result_database,
                read_only=read_only,
                repository_database=self._database,
            )
        except ValueError as exc:
            exc.add_note(f"Loading pipeline {name!r} at version {ver}.")
            raise
        # The saved job alone decides whether the job loads: a publication record
        # that cannot be decoded leaves ``publication`` unset, never refuses an
        # otherwise readable job (CodeRabbit on PR 766).
        try:
            publication = _decoded_publication(name, ver, row)
        except RuntimeError:
            logger.warning(
                "Pipeline %r at version %s is loaded without its publication "
                "record, which cannot be read.",
                name,
                ver,
                exc_info=True,
            )
            return job
        if isinstance(job, SourceOnlyPipelineJob):
            return replace(job, publication=publication)
        job._publication = publication  # pyright: ignore[reportPrivateUsage]  # the record of this load (ITL-2260)
        return job

    def publication(
        self, name: str | tuple[str, ...], ver: int | None = None
    ) -> PipelinePublication:
        """Return the record of one publication.

        Args:
            name: Pipeline name as a string or tuple of name components.
            ver: Publication to describe. Defaults to the latest version.

        Returns:
            The publication's record, as `list_versions` lists it.

        Raises:
            KeyError: If the name or requested version has no publication.
            ValueError: If the name or version is invalid.
            RuntimeError: If the stored publication cannot be read.
        """
        name, ver, row = self._publication_row(name, ver)
        return _decoded_publication(name, ver, row)

    def read_json(self, name: str | tuple[str, ...], ver: int | None = None) -> str:
        """Return the stored JSON document of one publication.

        The text is exactly what ``load`` rebuilds the job from and what its
        ``validator`` is given (ITL-2267). A later publish never changes the
        document of an earlier version.

        Args:
            name: Pipeline name as a string or tuple of name components.
            ver: Publication to read. Defaults to the latest version.

        Returns:
            The publication's saved job document, as stored.

        Raises:
            KeyError: If the name or requested version has no publication.
            ValueError: If the name or version is invalid.
            RuntimeError: If the stored publication cannot be read.
        """
        name, ver, row = self._publication_row(name, ver)
        return _stored_document(name, ver, row)

    def _saved_publication(
        self, name: str | tuple[str, ...], ver: int | None
    ) -> tuple[tuple[str, ...], int, str]:
        """Return the name, version, and saved job text of a publication."""
        name, ver, row = self._publication_row(name, ver)
        return name, ver, _stored_document(name, ver, row)

    def _publication_row(
        self, name: str | tuple[str, ...], ver: int | None
    ) -> tuple[tuple[str, ...], int, pa.Table]:
        """Return the name, version, and stored Arrow row of a publication."""
        name = _name_tuple(name)
        if ver is None:
            # Decode only the selected record's metadata. An older record's
            # unreadable metadata does not prevent choosing the latest version.
            versions = self._publications(name, columns=(_VERSION,))
            if not versions:
                raise KeyError(f"Pipeline {name!r} has no publications.")
            ver = max(cast(int, row[_VERSION]) for row in versions)
        elif not isinstance(ver, int) or isinstance(ver, bool) or ver < 1:
            raise ValueError("A publication version must be a positive integer.")
        else:
            self._database.refresh_table(_TABLE_PATH)

        rows = self._publication_rows(name, ver)
        if rows is None or not rows.num_rows:
            raise KeyError(f"Pipeline {name!r} has no publication at version {ver}.")
        return name, ver, rows.slice(0, 1)
