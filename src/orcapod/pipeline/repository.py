"""Publish and retrieve versioned snapshots of saved pipeline jobs."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Set
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from io import StringIO
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import pyarrow as pa

from orcapod.contexts import get_default_context_key
from orcapod.contexts.stored import keep_rows_of_data_context, with_data_context
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.databases._pending_commits import PendingCommit, observe_records
from orcapod.errors import SpiralDBWritePermissionError
from orcapod.hashing.labelled_hash import canonical_json
from orcapod.pipeline.job import PipelineJob
from orcapod.pipeline.source_only_job import SourceOnlyPipelineJob
from orcapod.protocols.database_protocols import PublisherIdentityProtocol
from orcapod.system_constants import PIPELINE_REPOSITORY_SCHEMA_VERSION, constants
from orcapod.types import CacheMode, ContentHash

if TYPE_CHECKING:
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


_TABLE_PATH = ("_pipeline_repository", PIPELINE_REPOSITORY_SCHEMA_VERSION)
_RECORD_ID = "__record_id"
_NAME = "pipeline_name"
_VERSION = "version"
_PUBLISHED_AT = "published_at"
_JOB_HASH = "job_hash"
_FUNCTION_NODES = "function_nodes"
_AUTHOR = "author"
_DESCRIPTION = "description"
_SAVED_JOB = "saved_job"
_METADATA_COLUMNS = (
    _NAME,
    _VERSION,
    _PUBLISHED_AT,
    _JOB_HASH,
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
        pa.field(_FUNCTION_NODES, pa.large_string(), nullable=False),
        pa.field(_AUTHOR, pa.large_string()),
        pa.field(_DESCRIPTION, pa.large_string()),
        pa.field(_SAVED_JOB, pa.large_string(), nullable=False),
    ]
)

PIPELINE_JSON_HASH_LABEL = "pipeline_json_v1"

_PublicationContent = tuple[str, tuple[str, ...]]
_RetryKey = tuple[tuple[str, ...], _PublicationContent]


def _publication_hash(document: dict[str, Any]) -> ContentHash:
    """Hash the saved document's graph, bindings and bound node identities."""
    snapshot = document.copy()
    snapshot.pop("orcapod_version", None)
    blueprint = dict(snapshot["pipeline"])
    blueprint.pop("orcapod_version", None)
    blueprint["edges"] = sorted(blueprint["edges"])
    run = dict(snapshot["run"])
    for field in ("run_id", "expected_rows", "status", "unbound_sources"):
        run.pop(field, None)
    snapshot.update(pipeline=blueprint, run=run)
    return ContentHash(
        method=PIPELINE_JSON_HASH_LABEL,
        digest=hashlib.sha256(canonical_json(snapshot)).digest(),
    )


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
        job_hash: The labelled whole-job hash.
        function_nodes: Sorted labels of the saved function nodes.
        author: The supplied author or authenticated identity, if available.
        description: The optional description supplied at publication time.
        operator_nodes: Sorted labels of the saved operators with caching enabled.
    """

    name: tuple[str, ...]
    version: int
    published_at: datetime
    job_hash: str
    function_nodes: tuple[str, ...]
    author: str | None
    description: str | None
    operator_nodes: tuple[str, ...] = ()

    @property
    def _content(self) -> _PublicationContent:
        """Identify equivalent publications without changing the saved job hash."""
        return self.job_hash, self.operator_nodes


class PipelinePublicationConflictError(RuntimeError):
    """Another writer stored a different publication at the same name and version."""


def _publication_from_row(row: dict[str, object]) -> PipelinePublication:
    """Decode a row written with the repository schema."""
    labels = json.loads(cast(str, row[_FUNCTION_NODES]))
    # Keep the original metadata column and accept earlier function-label arrays.
    function_nodes, operator_nodes = (
        (labels["function_nodes"], labels["operator_nodes"])
        if isinstance(labels, dict)
        else (labels, ())
    )
    return PipelinePublication(
        name=tuple(json.loads(cast(str, row[_NAME]))),
        version=cast(int, row[_VERSION]),
        published_at=datetime.fromisoformat(cast(str, row[_PUBLISHED_AT])),
        job_hash=cast(str, row[_JOB_HASH]),
        function_nodes=tuple(function_nodes),
        author=cast(str | None, row[_AUTHOR]),
        description=cast(str | None, row[_DESCRIPTION]),
        operator_nodes=tuple(operator_nodes),
    )


class PipelineRepository:
    """Store saved jobs in a database, with a version history for each name.

    Publish to a given name from one writer at a time. The repository database
    holds job definitions and publication metadata. A loaded job's saved
    bindings and database overrides determine where its node results live.
    """

    def __init__(self, database: ArrowDatabaseProtocol) -> None:
        """Open a repository relative to the supplied database view."""
        self._database: ArrowDatabaseProtocol = database
        self._context_key: str = get_default_context_key()
        self._retries: dict[_RetryKey, tuple[PipelinePublication, str]] = {}
        # A refused restage can need verification while the accepted candidate
        # remains eligible for another attempt.
        self._refused_versions: dict[_RetryKey, int] = {}

    def _record_id(self, name: tuple[str, ...], version: int) -> bytes:
        """Encode a unique key across data contexts, names and versions."""
        return json.dumps(
            (self._context_key, name, version), separators=(",", ":")
        ).encode("utf-8")

    def _publications(
        self, name: tuple[str, ...] | None = None
    ) -> list[PipelinePublication]:
        """Read publication metadata in the current data context."""
        filters = {constants.DATA_CONTEXT_COL: self._context_key}
        if name is not None:
            filters[_NAME] = json.dumps(name, separators=(",", ":"))
        self._database.refresh_table(_TABLE_PATH)
        rows = self._database.get_records_with_column_value(
            _TABLE_PATH,
            filters,
            columns=_METADATA_COLUMNS,
            committed_only=True,
        )
        if rows is None:
            return []
        return [_publication_from_row(row) for row in rows.to_pylist()]

    def publish(
        self,
        job: PipelineJob,
        name: str | tuple[str, ...] | None = None,
        author: str | None = None,
        description: str | None = None,
    ) -> PipelinePublication:
        """Publish a saved snapshot and return its publication.

        Operators with `CacheMode.LOG` or `CacheMode.REPLAY` are listed by label
        and available as stored sources when their cached rows are accessible.
        Operators with `CacheMode.OFF` are omitted from the published outputs.
        If the job hash and published operator labels match the latest publication,
        this returns that publication with its original metadata.

        Args:
            job: The compiled job to publish.
            name: Repository name. Defaults to the job's pipeline name.
            author: Publication author. Defaults to the authenticated identity
                when available, or `None`.
            description: Optional free text for the new publication.

        Raises:
            PipelinePublicationConflictError: If another writer stored a
                different publication at the chosen version.
            SpiralDBWritePermissionError: If SpiralDB refuses the write with a
                response that suggests missing write access.
            ValueError: If the name is empty, the database discards records,
                or the job cannot be saved.
        """
        name = _name_tuple(job.name if name is None else name)
        if not self._database.stores_records:
            raise ValueError("Publishing requires a database that stores records.")
        saved_text = job._saved_text()
        document = json.loads(saved_text)
        job_hash = _publication_hash(document).to_string()
        descriptors = document["pipeline"]["nodes"].values()
        operator_nodes = tuple(
            sorted(
                label
                for label, node in job.nodes.items()
                if isinstance(node, OperatorJobNode)
                and node.cache_mode in (CacheMode.LOG, CacheMode.REPLAY)
            )
        )
        content = (job_hash, operator_nodes)
        latest = self._latest(name, for_publish=True)
        retry_key = (name, content)
        if latest is not None and latest._content == content:
            _ = self._retries.pop(retry_key, None)
            _ = self._refused_versions.pop(retry_key, None)
            return latest
        version = 1 if latest is None else latest.version + 1
        retry = self._retries.get(retry_key)
        accepted_version = retry[0].version if retry is not None else None
        refused_version = self._refused_versions.get(retry_key)
        for attempted_version in dict.fromkeys((accepted_version, refused_version)):
            if attempted_version is None:
                continue
            rows = self._publication_rows(name, attempted_version)
            if rows is not None and rows.num_rows:
                committed = _publication_from_row(rows.to_pylist()[0])
                self._retire_refused_retries(
                    name, {attempted_version: committed._content}
                )
                if committed._content == content:
                    _ = self._retries.pop(retry_key, None)
                    _ = self._refused_versions.pop(retry_key, None)
                    return committed
        _ = self._refused_versions.pop(retry_key, None)
        if retry is not None:
            original, original_text = retry
            return self._write_publication(
                replace(original, version=version), original_text
            )

        function_nodes = tuple(
            sorted(
                node["label"]
                for node in descriptors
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
            author=author,
            description=description,
            operator_nodes=operator_nodes,
        )
        return self._write_publication(publication, saved_text)

    def _write_publication(
        self, publication: PipelinePublication, saved_text: str
    ) -> PipelinePublication:
        """Stage one candidate and resolve its outcome from committed storage."""
        record_id = self._record_id(publication.name, publication.version)
        retry_key = (publication.name, publication._content)
        labels: tuple[str, ...] | dict[str, tuple[str, ...]] = (
            publication.function_nodes
        )
        if publication.operator_nodes:
            labels = {
                "function_nodes": publication.function_nodes,
                "operator_nodes": publication.operator_nodes,
            }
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
                    _FUNCTION_NODES: json.dumps(labels, separators=(",", ":")),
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
        location = f"Pipeline {publication.name!r} at version {publication.version}"
        if row is None:
            if write_error is not None:
                raise write_error
            raise RuntimeError(f"{location} is missing after publication.")
        committed = _publication_from_row(row)
        matches = committed._content == publication._content
        self._retire_refused_retries(
            publication.name, {publication.version: committed._content}
        )
        if accepted or matches:
            _ = self._retries.pop(retry_key, None)
            _ = self._refused_versions.pop(retry_key, None)
        if not matches:
            raise PipelinePublicationConflictError(
                f"{location} was written by another publisher. Publish again to retry."
            )
        return committed

    def _retire_refused_retries(
        self, name: tuple[str, ...], committed: Mapping[int, _PublicationContent]
    ) -> None:
        """Discard verification entries disproved by committed publications."""
        obsolete = [
            (retry_name, content)
            for (retry_name, content), version in list(self._refused_versions.items())
            if retry_name == name
            and version in committed
            and content != committed[version]
        ]
        for key in obsolete:
            _ = self._refused_versions.pop(key, None)

    def _publication_rows(self, name: tuple[str, ...], version: int) -> pa.Table | None:
        rows = self._database.get_record_by_id(
            _TABLE_PATH, self._record_id(name, version), committed_only=True
        )
        return (
            None if rows is None else keep_rows_of_data_context(rows, self._context_key)
        )

    def list_pipelines(
        self, *, prefix: str | tuple[str, ...] = ()
    ) -> list[PipelinePublication]:
        """Return latest publications matching a name-component prefix, sorted by name."""
        leading = _name_tuple(prefix) if prefix != () else ()
        latest: dict[tuple[str, ...], PipelinePublication] = {}
        for publication in self._publications():
            if publication.name[: len(leading)] != leading:
                continue
            existing = latest.get(publication.name)
            if existing is None or publication.version > existing.version:
                latest[publication.name] = publication
        return [latest[name] for name in sorted(latest)]

    def list_versions(self, name: str | tuple[str, ...]) -> list[PipelinePublication]:
        """Return publications for the name, sorted by version, or an empty list."""
        return sorted(
            self._publications(_name_tuple(name)), key=lambda row: row.version
        )

    def _latest(
        self, name: tuple[str, ...], *, for_publish: bool = False
    ) -> PipelinePublication | None:
        """Read the highest version and reconcile verification entries on publish."""
        publications = self._publications(name)
        if for_publish and self._refused_versions:
            self._retire_refused_retries(
                name, {row.version: row._content for row in publications}
            )
        return max(publications, key=lambda row: row.version, default=None)

    @overload
    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: Literal[False] = False,
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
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
    ) -> PipelineJob | SourceOnlyPipelineJob: ...

    def load(
        self,
        name: str | tuple[str, ...],
        ver: int | None = None,
        *,
        read_only: bool = False,
        database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
    ) -> PipelineJob | SourceOnlyPipelineJob:
        """Load a published job with the same rules as `PipelineJob.load`.

        An omitted keyed SpiralDB binding can reuse the repository database when
        its saved identity identifies the same database and table scope.
        This applies independently to the job and separate result databases.

        Args:
            name: Pipeline name as a string or tuple of name components.
            ver: Publication to load. Defaults to the latest version.
            read_only: Open the provisional stored source view of the job,
                including published operator outputs.
                Function results in a saved separate database require a live
                handle, either an explicit ``result_database`` or a matching
                keyed SpiralDB repository database.
            database: Optional override for the job's database binding.
            result_database: Optional override for the job's result database binding.

        Returns:
            A `PipelineJob` by default, or a `SourceOnlyPipelineJob` when
            `read_only=True`.

        Raises:
            KeyError: If the name or requested version has no publication.
            ValueError: If the name or version is invalid, or the job cannot be loaded.
        """
        name = _name_tuple(name)
        if ver is None:
            latest = self._latest(name)
            if latest is None:
                raise KeyError(f"Pipeline {name!r} has no publications.")
            ver = latest.version
        elif not isinstance(ver, int) or isinstance(ver, bool) or ver < 1:
            raise ValueError("A publication version must be a positive integer.")
        else:
            self._database.refresh_table(_TABLE_PATH)

        rows = self._publication_rows(name, ver)
        if rows is None or not rows.num_rows:
            raise KeyError(f"Pipeline {name!r} has no publication at version {ver}.")
        row = rows.to_pylist()[0]
        saved_text = cast(str, row[_SAVED_JOB])
        try:
            return PipelineJob._load_saved_job(
                StringIO(saved_text),
                database=database,
                result_database=result_database,
                read_only=read_only,
                repository_database=self._database,
                published_operator_nodes=(
                    _publication_from_row(row).operator_nodes if read_only else None
                ),
            )
        except ValueError as exc:
            exc.add_note(f"Loading pipeline {name!r} at version {ver}.")
            raise
