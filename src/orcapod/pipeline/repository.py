"""Publish and retrieve versioned snapshots of saved pipeline jobs."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from io import StringIO
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa

from orcapod.contexts import get_default_context_key
from orcapod.contexts.stored import keep_rows_of_data_context, with_data_context
from orcapod.hashing.labelled_hash import canonical_json
from orcapod.pipeline.job import PipelineJob
from orcapod.protocols.database_protocols import PublisherIdentityProtocol
from orcapod.system_constants import PIPELINE_REPOSITORY_SCHEMA_VERSION, constants
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


_TABLE_PATH = ("_pipeline_repository", PIPELINE_REPOSITORY_SCHEMA_VERSION)
_RECORD_ID = "__record_id"
_NAME = "pipeline_name"
_VERSION = "version"
_PUBLISHED_AT = "published_at"
_JOB_HASH = "job_hash"
_FUNCTION_NODES = "function_nodes"
_PUBLISHER = "publisher"
_DESCRIPTION = "description"
_SAVED_JOB = "saved_job"
_METADATA_COLUMNS = (
    _NAME,
    _VERSION,
    _PUBLISHED_AT,
    _JOB_HASH,
    _FUNCTION_NODES,
    _PUBLISHER,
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
        pa.field(_PUBLISHER, pa.large_string()),
        pa.field(_DESCRIPTION, pa.large_string()),
        pa.field(_SAVED_JOB, pa.large_string(), nullable=False),
    ]
)

PIPELINE_JOB_PUBLICATION_HASH_LABEL = "pipeline_job_publication_v1"


def _publication_hash(document: dict[str, Any]) -> ContentHash:
    """Hash the saved document's graph, bindings and readable run state."""
    snapshot = document.copy()
    snapshot.pop("orcapod_version", None)
    blueprint = dict(snapshot["pipeline"])
    blueprint.pop("orcapod_version", None)
    blueprint["edges"] = sorted(blueprint["edges"])
    run = dict(snapshot["run"])
    run.pop("run_id", None)
    run.pop("expected_rows", None)
    snapshot.update(pipeline=blueprint, run=run)
    return ContentHash(
        method=PIPELINE_JOB_PUBLICATION_HASH_LABEL,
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
        name: The pipeline's name components.
        version: The publication number for this name, starting at 1.
        published_at: The publication time in UTC.
        job_hash: The labelled whole-job hash.
        function_nodes: Sorted labels of the saved function nodes.
        publisher: The authenticated identity when available, or `None`.
        description: The optional description supplied at publication time.
    """

    name: tuple[str, ...]
    version: int
    published_at: datetime
    job_hash: str
    function_nodes: tuple[str, ...]
    publisher: str | None
    description: str | None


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
            _TABLE_PATH, filters, columns=_METADATA_COLUMNS
        )
        if rows is None:
            return []
        return [
            PipelinePublication(
                name=tuple(json.loads(cast(str, row[_NAME]))),
                version=cast(int, row[_VERSION]),
                published_at=datetime.fromisoformat(cast(str, row[_PUBLISHED_AT])),
                job_hash=cast(str, row[_JOB_HASH]),
                function_nodes=tuple(json.loads(cast(str, row[_FUNCTION_NODES]))),
                publisher=cast(str | None, row[_PUBLISHER]),
                description=cast(str | None, row[_DESCRIPTION]),
            )
            for row in rows.to_pylist()
        ]

    def publish(
        self, job: PipelineJob, *, description: str | None = None
    ) -> PipelinePublication:
        """Publish a saved snapshot under `job.name` and return its publication.

        Identical job content to the latest publication returns that publication
        and preserves its version, timestamp, publisher and description.

        Args:
            job: The compiled job to publish.
            description: Optional free text for the new publication.

        Raises:
            ValueError: If the name is empty, the database discards records,
                or the job cannot be saved.
        """
        name = _name_tuple(job.name)
        if not self._database.stores_records:
            raise ValueError("Publishing requires a database that stores records.")
        saved_text = job._saved_text()
        document = json.loads(saved_text)
        job_hash = _publication_hash(document).to_string()
        latest = self._latest(name)
        if latest is not None and latest.job_hash == job_hash:
            # A retry may see the row that its database queued before a failed flush.
            record_id = self._record_id(name, latest.version)
            if self._database.pending_result(_TABLE_PATH, record_id) is not None:
                self._database.flush_batch(_TABLE_PATH)
            return latest
        function_nodes = tuple(
            sorted(
                node["label"]
                for node in document["pipeline"]["nodes"].values()
                if node["node_type"] in ("function", "side_effect_function")
            )
        )
        publisher = (
            self._database.get_publisher_identity()
            if isinstance(self._database, PublisherIdentityProtocol)
            else None
        )
        publication = PipelinePublication(
            name=name,
            version=1 if latest is None else latest.version + 1,
            published_at=datetime.now(timezone.utc),
            job_hash=job_hash,
            function_nodes=function_nodes,
            publisher=publisher,
            description=description,
        )
        row = pa.Table.from_pylist(
            [
                {
                    _RECORD_ID: self._record_id(name, publication.version),
                    _NAME: json.dumps(name, separators=(",", ":")),
                    _VERSION: publication.version,
                    _PUBLISHED_AT: publication.published_at.isoformat(
                        timespec="microseconds"
                    ),
                    _JOB_HASH: job_hash,
                    _FUNCTION_NODES: json.dumps(function_nodes, separators=(",", ":")),
                    _PUBLISHER: publisher,
                    _DESCRIPTION: description,
                    _SAVED_JOB: saved_text,
                }
            ],
            schema=_PUBLICATION_SCHEMA,
        )
        self._database.add_records(
            _TABLE_PATH,
            with_data_context(row, self._context_key),
            _RECORD_ID,
        )
        self._database.flush_batch(_TABLE_PATH)
        return publication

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

    def _latest(self, name: tuple[str, ...]) -> PipelinePublication | None:
        """Return the highest-numbered publication of this name, if any."""
        return max(self._publications(name), key=lambda row: row.version, default=None)

    def load(
        self,
        name: str | tuple[str, ...],
        database: ArrowDatabaseProtocol | None = None,
        *,
        version: int | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
    ) -> PipelineJob:
        """Load a published job with the same rules as `PipelineJob.load`.

        Args:
            name: Pipeline name as a string or tuple of name components.
            database: Optional override for the job's database binding.
            version: Publication to load. Defaults to the latest version.
            result_database: Optional override for the job's result database binding.

        Raises:
            KeyError: If the name or requested version has no publication.
            ValueError: If the name or version is invalid, or the job cannot be loaded.
        """
        name = _name_tuple(name)
        if version is None:
            latest = self._latest(name)
            if latest is None:
                raise KeyError(f"Pipeline {name!r} has no publications.")
            version = latest.version
        elif not isinstance(version, int) or isinstance(version, bool) or version < 1:
            raise ValueError("A publication version must be a positive integer.")
        else:
            self._database.refresh_table(_TABLE_PATH)

        rows = self._database.get_record_by_id(
            _TABLE_PATH, self._record_id(name, version)
        )
        if rows is not None:
            rows = keep_rows_of_data_context(rows, self._context_key)
        if rows is None or not rows.num_rows:
            raise KeyError(
                f"Pipeline {name!r} has no publication at version {version}."
            )
        saved_text = cast(str, rows[_SAVED_JOB][0].as_py())
        try:
            return PipelineJob._load_saved_job(
                StringIO(saved_text), database=database, result_database=result_database
            )
        except ValueError as exc:
            exc.add_note(f"Loading pipeline {name!r} at version {version}.")
            raise
