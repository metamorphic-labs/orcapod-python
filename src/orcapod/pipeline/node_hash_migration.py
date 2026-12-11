"""Carry stored pipeline and operator-cache rows into the node-hash layout (ITL-2239).

ITL-2237 stores, on every function pipeline row and every operator cache row, the
node hash of the node that wrote it (``__node_hash``), and moves the layouts from
``pdb_v2`` to ``pdb_v3`` and from ``odb_v3`` to ``odb_v4``. A table at the earlier
layout is never read as current, so a job's stored rows are not seen after the
upgrade until they are carried over or rebuilt.

A row's node hash cannot be read from the row: it comes from the pipeline's
structure and slot names. So the assistant works from saved jobs. For each
function and operator node of each job it computes the node hash, finds the table
of the earlier layout under the node's name (by listing the database), reads the
rows that hold the node's saved run content hash and can be traced to the job, and
writes them, with the node hash, into the current table. Every stored value stays
as it was; only the row key is computed again under the current recipe, because the
node hash is part of it: the record id (``__pipeline_record_id``) of a pipeline
row, the ``_record_hash`` of an operator cache row.

The migration is best effort. The earlier layout did not record which job wrote a
row, so the assistant recovers only what the stored rows let it trace, and refuses
rather than guesses. It guarantees:

- No row is attributed to a node it cannot be traced to. A pipeline row belongs to
  a job when the job's result store holds the row's result and every function
  result its source info tokens name; an operator cache row when the job's result
  stores hold every function result its source info tokens name. Rows that two jobs
  share in that sense (one content hash, one result store) are written for each,
  and reported. Every other row is left out and counted.
- Every carried value is the stored value, bit for bit (floats at any depth
  included); every written row and every row the current table already held under
  a migrated key is read back from committed storage and checked.
- Nothing is written before every given job is loaded and every node planned; the
  earlier tables and the result tables are never changed.

It does not recover what the earlier layout could not record per job. A row two jobs
share keeps its provenance flags as stored: ``__computed`` is ``True`` for every
job that claims a row the first job computed, where a run of this version would
record ``False`` for the second job. ``__computed`` is provenance metadata: no
cache lookup reads it.

Only Delta Lake databases and writable SpiralDB databases are supported. A second
run writes nothing new.
"""

from __future__ import annotations

import json
import uuid
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import pyarrow as pa
import pyarrow.compute as pc

import orcapod.core.row_ids as row_ids
from orcapod.contexts.stored import keep_rows_of_data_context, tables_of_another_layout
from orcapod.core.nodes.function_node import PIPELINE_RUN_ID_COL, FunctionJobNode
from orcapod.core.nodes.operator_node import (
    OPERATOR_RECORDED_AT_COL,
    OperatorJobNode,
    operator_row_key,
    operator_row_preimage,
)
from orcapod.core.result_cache import read_stored_result_table
from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
from orcapod.databases.delta_lake_databases import DeltaTableDatabase
from orcapod.errors import TableListingNotSupportedError
from orcapod.system_constants import (
    OPERATOR_DB_SCHEMA_VERSION,
    PIPELINE_DB_SCHEMA_VERSION,
    constants,
)
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.pipeline.job import PipelineJob
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
    from orcapod.protocols.hashing_protocols import ArrowHasherProtocol

# The layouts before ITL-2237, the ones this assistant reads.
PREVIOUS_PIPELINE_LAYOUT = "pdb_v2"
PREVIOUS_OPERATOR_LAYOUT = "odb_v3"

# The name the row key is read and written under (each database stores it under
# its own name).
_ROW_KEY = "__migration_row_key"

# Why a row is not carried over.
SKIP_OTHER_DATA_CONTEXT = "written in another data context"
SKIP_KEY_NOT_REPRODUCED = "its stored key does not follow the earlier recipe"
SKIP_NOT_TRACED = (
    "it names a function result this job's result stores do not hold "
    "(another job's, or deleted)"
)
# Why a node is not migrated.
NODE_NO_OLD_TABLE = "no table at the earlier layout"
NODE_NO_RUN = "no saved run content hash (never run, or an unbound source)"
NODE_NO_DATABASE = "no pipeline database attached"

# What happened to a node.
Status = Literal["migrated", "dry run", "skipped", "failed", "not attempted"]

# Columns a run fills on its own: a row the current table holds under a migrated
# key may differ from the earlier row in these only (it was written by a run of
# this version, not by the migration).
_RUN_WRITTEN = {
    "function": ("__computed", PIPELINE_RUN_ID_COL, "__recorded_at"),
    "operator": (OPERATOR_RECORDED_AT_COL,),
}


class NodeHashMigrationError(ValueError):
    """The migration is refused before anything is written."""


class UnsupportedMigrationDatabaseError(NodeHashMigrationError):
    """The database is not a Delta Lake or writable SpiralDB database."""


class NodeHashMigrationVerificationError(RuntimeError):
    """A row read back differs from what was written, or from the earlier row.

    Attributes:
        report: Which nodes were migrated, which failed and which were not
            attempted.
    """

    def __init__(self, message: str, report: NodeHashMigrationReport) -> None:
        super().__init__(message)
        self.report = report


@dataclass(frozen=True)
class NodeMigration:
    """What the assistant did, or would do on a dry run, for one node.

    Attributes:
        job: The saved job file the node comes from.
        label: The node's label.
        kind: ``"function"`` (a pipeline table) or ``"operator"`` (a cache table).
        status: ``"migrated"`` (written and checked), ``"dry run"``,
            ``"skipped"`` (see ``skipped``), ``"failed"`` (see ``failure``) or
            ``"not attempted"`` (an earlier node failed).
        node_hash: The node hash written on the node's rows, as text; ``None``
            where it is undefined (a custom operator, or a step after one): the rows
            then carry a null node hash, as a run of this version writes them.
        old_table: The table at the earlier layout, from the root of the
            database; ``None`` for a node skipped before it was looked for.
        new_table: The table at the current layout, from the root of the database.
        rows_migrated: Rows written (on a dry run: rows that would be written).
        rows_already_present: Rows the current table already holds, checked
            against the earlier rows.
        rows_skipped: Rows not carried over, by reason.
        claimed_from: The other claimants of rows this node carries: given nodes
            (``job: label``) that carry the same earlier rows under another node
            hash, and node hashes an earlier migration wrote them under.
        rows_claimed: The carried rows shared that way.
        other_tables: For a node with no table at its own earlier-layout path, the
            earlier-layout tables under its name (another node's, or another
            version's); none of them is read for it.
        skipped: Why the whole node was skipped, or ``None``.
        failure: Why the node failed, or ``None``.
    """

    job: str
    label: str
    kind: Literal["function", "operator"]
    status: Status
    node_hash: str | None = None
    old_table: tuple[str, ...] | None = None
    new_table: tuple[str, ...] | None = None
    rows_migrated: int = 0
    rows_already_present: int = 0
    rows_skipped: Mapping[str, int] = field(default_factory=dict)
    claimed_from: tuple[str, ...] = ()
    rows_claimed: int = 0
    other_tables: tuple[tuple[str, ...], ...] = ()
    skipped: str | None = None
    failure: str | None = None


@dataclass(frozen=True)
class NodeHashMigrationReport:
    """The per-node outcome of ``migrate_node_hash_layout``.

    Attributes:
        dry_run: Whether nothing was written.
        nodes: One entry per function and operator node of the given jobs.
    """

    dry_run: bool
    nodes: tuple[NodeMigration, ...]

    @property
    def rows_migrated(self) -> int:
        """The rows written (or, on a dry run, to be written) over all nodes."""
        return sum(node.rows_migrated for node in self.nodes)

    def summary(self) -> str:
        """Return the report as text, one paragraph per node."""
        verb = "to migrate" if self.dry_run else "migrated"
        failed = [node for node in self.nodes if node.status == "failed"]
        if self.dry_run:
            head = "Dry run: nothing written."
        elif failed:
            head = "Migration stopped: a check failed."
        else:
            head = "Migration done."
        lines = [f"{head} {self.rows_migrated} rows {verb}."]
        for node in self.nodes:
            lines.append(f"{node.job}: {node.label} ({node.kind}): {node.status}")
            if node.skipped is not None:
                lines.append(f"  skipped: {node.skipped}")
                for table in node.other_tables:
                    lines.append(
                        "  earlier-layout table under its name, not this node's: "
                        + "/".join(table)
                    )
                continue
            if node.failure is not None:
                lines.append(f"  failed: {node.failure}")
            lines.append(f"  from {'/'.join(node.old_table or ())}")
            lines.append(f"  to   {'/'.join(node.new_table or ())}")
            lines.append(
                "  node hash: "
                + (node.node_hash or "null (undefined: after a custom operator)")
            )
            lines.append(
                f"  rows {verb}: {node.rows_migrated}; already present: "
                f"{node.rows_already_present}"
            )
            for reason, count in sorted(node.rows_skipped.items()):
                lines.append(f"  rows skipped ({reason}): {count}")
            if node.claimed_from:
                lines.append(
                    f"  rows claimed from a shared content hash: {node.rows_claimed} "
                    f"(also carried for {', '.join(node.claimed_from)})"
                )
        return "\n".join(lines)


def require_supported_database(database: object) -> None:
    """Refuse a database the assistant does not migrate.

    Args:
        database: A pipeline database.

    Raises:
        UnsupportedMigrationDatabaseError: Unless it is a Delta Lake database or a
            writable SpiralDB database.
    """
    if isinstance(database, DeltaTableDatabase):
        return
    if isinstance(database, ConnectorArrowDatabase) and database.spiral_writable:
        return
    raise UnsupportedMigrationDatabaseError(
        "The node-hash migration supports Delta Lake databases "
        "(DeltaTableDatabase) and writable SpiralDB databases (SpiralDatabase) "
        f"only; this job's pipeline database is a {type(database).__name__}. "
        "Run the job again instead: a run rebuilds its pipeline rows from the "
        "stored results without calling the function."
    )


@dataclass
class _Plan:
    """One node's work, computed before anything is written."""

    job: str
    label: str
    kind: Literal["function", "operator"]
    database: Any
    node_hash: ContentHash | None
    content_hash: ContentHash
    data_context_key: str
    hasher: ArrowHasherProtocol
    old_path: tuple[str, ...]
    new_path: tuple[str, ...]
    location: str
    # The job's function results: function uri text to result ids (hex), and
    # this node's own result ids (a function node only).
    results: Mapping[str, set[str]]
    own_results: set[bytes] | None
    # The carried rows (new layout, new keys) and their keys under the earlier
    # recipe, in the same order.
    rows: pa.Table | None = None
    old_keys: list[bytes] = field(default_factory=list)
    skipped: dict[str, int] = field(default_factory=dict)
    # Node hashes an earlier migration wrote this node's earlier rows under.
    migrated_beside: dict[str, set[bytes]] = field(default_factory=dict)
    # Set when the rows are written or checked.
    written: int = 0
    present: int = 0
    status: Status = "not attempted"
    failure: str | None = None

    @property
    def node_hash_value(self) -> bytes | None:
        """The stored ``__node_hash`` value, or ``None`` where it is undefined."""
        return None if self.node_hash is None else self.node_hash.to_prefixed_digest()


def migrate_node_hash_layout(
    jobs: str | Path | Sequence[str | Path],
    database: ArrowDatabaseProtocol | None = None,
    *,
    result_database: ArrowDatabaseProtocol | None = None,
    dry_run: bool = False,
) -> NodeHashMigrationReport:
    """Carry a job's stored rows from ``pdb_v2`` / ``odb_v3`` into the current layout.

    Best effort: see the module's docstring for what is guaranteed and what is
    not. Each saved job is loaded in full (a job given twice is migrated once). A
    node's node hash comes from the saved structure and slot names, so a node whose
    function cannot be imported is migrated too; a node whose node hash is
    undefined (a custom operator, or a step after one) is migrated with a null node
    hash, as a run of this version writes its rows. For each function and operator
    node, the earlier table at the node's path is found by listing the database
    under the node's name, and its rows that hold the node's saved run content hash
    and the job's data context, follow the earlier key recipe and can be traced to
    the job are written into the current table with the node's node hash, under the
    row key the current recipe gives. Rows the current table already holds are
    checked against the earlier rows and left as they are. Every written row is read
    back from committed storage and checked. Only the tables written are
    committed; nothing else pending on the database is.

    Args:
        jobs: The saved job file, or several. Give every job that shares the
            database: rows that two of them share are written for each.
        database: The pipeline database, in place of the saved one (as for
            ``PipelineJob.load``).
        result_database: The result database, in place of the saved one. It is
            read, to trace rows to the job, and never written.
        dry_run: Compute, check and report what would be written, and write
            nothing.

    Returns:
        The per-node report.

    Raises:
        NodeHashMigrationError: Before anything is written: a job holds an
            operator that is not registered (``register_operator``), or a
            database cannot list its tables.
        UnsupportedMigrationDatabaseError: A job's pipeline database is neither a
            Delta Lake nor a writable SpiralDB database; raised before anything is
            written.
        NodeHashMigrationVerificationError: A row read back, or a row the current
            table already held, differs from the earlier row. The migration stops
            there; the error's ``report`` says which nodes were migrated, which
            failed and which were not attempted. The earlier tables are unchanged,
            and a second run checks the rows already written again.
    """
    from orcapod.pipeline.job import PipelineJob

    given = [jobs] if isinstance(jobs, (str, Path)) else list(jobs)
    paths: list[str | Path] = []
    seen: set[Path] = set()
    for path in given:
        resolved = Path(path).resolve()
        if resolved not in seen:
            seen.add(resolved)
            paths.append(path)
    if database is not None:
        # Before a load, which attaches it to every node and can refuse it there.
        require_supported_database(database)
    for path in paths:
        _require_registered_operators(path)

    plans: list[_Plan] = []
    entries: list[NodeMigration | _Plan] = []
    for path in paths:
        job = PipelineJob.load(path, database, result_database=result_database)
        for entry in _plan_job(str(path), job):
            entries.append(entry)
            if isinstance(entry, _Plan):
                plans.append(entry)

    for plan in plans:
        _select_rows(plan)
    claims = _claims(plans)

    failed = False
    for plan in plans:
        if failed:
            break
        try:
            _apply(plan, dry_run=dry_run)
        except _CheckFailed as exc:
            plan.status = "failed"
            plan.failure = str(exc)
            failed = True

    report = NodeHashMigrationReport(
        dry_run=dry_run, nodes=tuple(_report_entry(entry, claims) for entry in entries)
    )
    if failed:
        lines = [
            f"{node.job}: {node.label}: {node.status}"
            + (f" ({node.failure})" if node.failure else "")
            for node in report.nodes
            if node.status != "skipped"
        ]
        raise NodeHashMigrationVerificationError(
            "The node-hash migration stopped at a failed check. Nodes:\n"
            + "\n".join(lines),
            report,
        )
    return report


def _report_entry(
    entry: NodeMigration | _Plan, claims: Mapping[int, tuple[tuple[str, ...], int]]
) -> NodeMigration:
    """Return the report entry of a node.

    Args:
        entry: A node's report entry (returned as it is) or its plan.
        claims: Each plan's other claimants and the number of rows they share,
            keyed by the plan's ``id``.

    Returns:
        The node's report entry.
    """
    if isinstance(entry, NodeMigration):
        return entry
    claimed_from, rows_claimed = claims[id(entry)]
    return NodeMigration(
        job=entry.job,
        label=entry.label,
        kind=entry.kind,
        status=entry.status,
        node_hash=None if entry.node_hash is None else entry.node_hash.to_string(),
        old_table=tuple(entry.database.base_path) + entry.old_path,
        new_table=tuple(entry.database.base_path) + entry.new_path,
        rows_migrated=entry.written,
        rows_already_present=entry.present,
        rows_skipped=dict(entry.skipped),
        claimed_from=claimed_from,
        rows_claimed=rows_claimed,
        failure=entry.failure,
    )


def _require_registered_operators(path: str | Path) -> None:
    """Refuse a saved job holding an operator this process cannot rebuild."""
    from orcapod.pipeline import serialization

    serialization._ensure_registries()  # pyright: ignore[reportPrivateUsage]  # the registries the load resolves operators from
    saved = json.loads(Path(path).read_text())
    nodes: Mapping[str, Any] = saved.get("pipeline", {}).get("nodes", {})
    for descriptor in nodes.values():
        if descriptor.get("node_type") != "operator":
            continue
        config = descriptor.get("operator_config") or {}
        class_name = config.get("class_name")
        if class_name not in serialization.OPERATOR_REGISTRY:
            raise NodeHashMigrationError(
                f"{path}: node {descriptor.get('label')!r} uses the operator "
                f"{class_name!r} (module {config.get('module_path')!r}), which is not "
                "registered in this process. Import it and call "
                f"orcapod.pipeline.serialization.register_operator({class_name!r}, "
                "<class>) before migrating; nothing was written."
            )


def _plan_job(path: str, job: PipelineJob) -> Iterable[NodeMigration | _Plan]:
    """Yield each function and operator node's plan, or why it is skipped."""
    results = _job_results(job)
    for label, node in sorted(job.nodes.items()):
        if isinstance(node, FunctionJobNode):
            kind: Literal["function", "operator"] = "function"
            old_layout, new_layout = (
                PREVIOUS_PIPELINE_LAYOUT,
                PIPELINE_DB_SCHEMA_VERSION,
            )
            name_path = tuple(node.node_name_path)
        elif isinstance(node, OperatorJobNode):
            kind = "operator"
            old_layout, new_layout = (
                PREVIOUS_OPERATOR_LAYOUT,
                OPERATOR_DB_SCHEMA_VERSION,
            )
            name_path = tuple(node.node_uri[:1])
        else:
            continue
        database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # the node's own pipeline database
        if database is None:
            yield NodeMigration(path, label, kind, "skipped", skipped=NODE_NO_DATABASE)
            continue
        require_supported_database(database)
        node_hash = node._stored_view_node_hash()  # pyright: ignore[reportPrivateUsage]  # the node hash a run writes on its rows
        node_hash_text = None if node_hash is None else node_hash.to_string()
        content_hash = node._stored_run_content_hash  # pyright: ignore[reportPrivateUsage]  # the saved run's content hash, which its rows hold
        if content_hash is None:
            yield NodeMigration(
                path,
                label,
                kind,
                "skipped",
                node_hash=node_hash_text,
                skipped=NODE_NO_RUN,
            )
            continue
        # The table the saved run wrote: with table_scope="content_hash" its path
        # holds the run's content hash, which a source rebuilt on load with another
        # identity no longer gives (review of PR 764).
        if isinstance(node, OperatorJobNode):
            base = tuple(node._stored_view_table_path[:-1])  # pyright: ignore[reportPrivateUsage]  # the saved run's table
        else:
            base = tuple(node._saved_view_pipeline_path(node._saved_view_hash)[:-1])  # pyright: ignore[reportPrivateUsage]  # the saved run's table
        old_path, new_path = base + (old_layout,), base + (new_layout,)
        if base[: len(name_path)] != name_path or not name_path:
            raise NodeHashMigrationError(
                f"{path}: node {label!r}: its table path {base} does not begin "
                f"with its name {name_path}; nothing was written."
            )
        candidates = _earlier_tables(database, name_path, old_layout)
        if old_path not in candidates:
            yield NodeMigration(
                path,
                label,
                kind,
                "skipped",
                node_hash=node_hash_text,
                old_table=tuple(database.base_path) + old_path,
                new_table=tuple(database.base_path) + new_path,
                other_tables=tuple(
                    tuple(database.base_path) + table for table in candidates
                ),
                skipped=NODE_NO_OLD_TABLE,
            )
            continue
        own_results = _result_ids(node) if isinstance(node, FunctionJobNode) else None
        yield _Plan(
            job=path,
            label=label,
            kind=kind,
            database=database,
            node_hash=node_hash,
            content_hash=content_hash,
            data_context_key=node.data_context_key,
            hasher=node.data_context.arrow_hasher,
            old_path=old_path,
            new_path=new_path,
            location=_location(database, old_path),
            results=results,
            own_results=own_results,
        )


def _earlier_tables(
    database: Any, name_path: tuple[str, ...], layout: str
) -> list[tuple[str, ...]]:
    """The tables at ``layout`` under ``name_path``, found by listing (ITL-954)."""
    try:
        listed = tables_of_another_layout(database, name_path)
    except TableListingNotSupportedError as exc:
        raise NodeHashMigrationError(
            f"The database {'/'.join(database.base_path) or '(root)'} cannot list "
            f"its tables ({exc}). The migration finds the earlier tables by listing "
            "them and never by a computed path; run the job again instead, which "
            "rebuilds its pipeline rows from the stored results. Nothing was written."
        ) from exc
    return sorted(path for path in listed if path[-1] == layout)


def _job_results(job: PipelineJob) -> dict[str, set[str]]:
    """Each function node's uri text (as its tokens name it) to its result ids (hex)."""
    results: dict[str, set[str]] = {}
    for node in job.nodes.values():
        if isinstance(node, FunctionJobNode):
            ids = _result_ids(node)
            results.setdefault(":".join(node.node_uri), set()).update(
                uuid.UUID(bytes=value).hex for value in ids
            )
    return results


def _result_ids(node: FunctionJobNode) -> set[bytes]:
    """The result ids (``__data_id`` values) the node's result store holds, committed,
    of the node's data context."""
    pod = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # the node's result store
    if pod is None:
        return set()
    database = pod.result_database
    path = node._saved_view_result_path(database, node._saved_view_hash)  # pyright: ignore[reportPrivateUsage]  # the saved run's result table
    table = read_stored_result_table(
        database,
        path,
        record_id_column=constants.DATA_RECORD_ID,
        committed_only=True,
    )
    if table is None:
        return set()
    table = keep_rows_of_data_context(table, node.data_context_key)
    return {
        value
        for value in table[constants.DATA_RECORD_ID].to_pylist()
        if isinstance(value, bytes)
    }


def _location(database: Any, path: tuple[str, ...]) -> str:
    """A text naming one table of one database, for telling shared tables apart."""
    return json.dumps(
        [database.to_config(), list(database.base_path), list(path)],
        sort_keys=True,
        default=str,
    )


def _token_texts(value: object) -> Iterable[str]:
    """Every source info token in a stored token value (a string or nested lists)."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:  # pyright: ignore[reportUnknownVariableType]  # nested token lists
            yield from _token_texts(item)


def _function_type_ids() -> set[str]:
    """Return the data function type ids a source info token's source can name.

    The serialization registries are initialized first; the ids are the keys of
    ``DATA_FUNCTION_REGISTRY``.
    """
    from orcapod.pipeline import serialization

    serialization._ensure_registries()  # pyright: ignore[reportPrivateUsage]  # the data function types a token's source can name
    return set(serialization.DATA_FUNCTION_REGISTRY)


def _traced(plan: _Plan, rows: pa.Table) -> list[bool]:
    """Whether each row can be traced to the plan's job.

    Every source info token that names a function result must name one the job's
    result stores hold; a pipeline row's own result (``__data_id``) must be in its
    node's result store. A token naming a source (no function) does not tell two
    jobs apart, and is accepted.
    """
    type_ids = _function_type_ids()
    prefix = (
        constants.INPUT_SOURCE_PREFIX
        if plan.kind == "function"
        else constants.SOURCE_PREFIX
    )
    token_columns = [
        rows[name].to_pylist() for name in rows.schema.names if name.startswith(prefix)
    ]
    data_ids = (
        rows[constants.DATA_RECORD_ID].to_pylist() if plan.kind == "function" else None
    )
    traced: list[bool] = []
    for index in range(rows.num_rows):
        ok = True
        if data_ids is not None:
            assert plan.own_results is not None
            ok = data_ids[index] in plan.own_results
        for column in token_columns:
            if not ok:
                break
            for token in _token_texts(column[index]):
                source, _, rest = token.partition("::")
                record = rest.rpartition("::")[0]
                if source in plan.results:
                    ok = record in plan.results[source]
                elif source.rpartition(":")[2] in type_ids:
                    # A function this job does not hold: not traceable to it.
                    ok = False
                if not ok:
                    break
        traced.append(ok)
    return traced


def _select_rows(plan: _Plan) -> None:
    """Find the node's rows in the earlier table and build them in the new layout."""
    old = plan.database.get_committed_records(plan.old_path, record_id_column=_ROW_KEY)
    if old is None:
        plan.rows = None
        return
    content = plan.content_hash.to_prefixed_digest()
    own = old.filter(
        pa.array(
            [
                value == content
                for value in old[constants.NODE_CONTENT_HASH_COL].to_pylist()
            ],
            pa.bool_(),
        )
    )
    in_context = own.num_rows
    own = keep_rows_of_data_context(own, plan.data_context_key)
    if own.num_rows < in_context:
        plan.skipped[SKIP_OTHER_DATA_CONTEXT] = in_context - own.num_rows

    keys = (
        _pipeline_keys(plan, own)
        if plan.kind == "function"
        else _operator_keys(plan, own)
    )
    reproduced = [key is not None for key in keys]
    if reproduced.count(False):
        plan.skipped[SKIP_KEY_NOT_REPRODUCED] = reproduced.count(False)
    own = own.filter(pa.array(reproduced, pa.bool_()))
    keys = [key for key in keys if key is not None]

    traced = _traced(plan, own)
    if traced.count(False):
        plan.skipped[SKIP_NOT_TRACED] = traced.count(False)
    own = own.filter(pa.array(traced, pa.bool_()))
    keys = [key for key, keep in zip(keys, traced, strict=True) if keep]

    plan.old_keys = [old_key for old_key, _ in keys]
    plan.rows = _with_node_hash(own, plan, [new_key for _, new_key in keys])
    _note_migrated_beside(plan, own)


def _pipeline_keys(plan: _Plan, rows: pa.Table) -> list[tuple[bytes, bytes] | None]:
    """Each pipeline row's earlier and current record id.

    ``None`` for a row whose stored key is not the ``pdb_v2`` record id of its own
    columns.
    """
    keys: list[tuple[bytes, bytes] | None] = []
    columns = [
        rows[name].to_pylist()
        for name in (
            constants.NODE_CONTENT_HASH_COL,
            row_ids.INSTANCE_ID_COL,
            constants.DATA_RECORD_ID,
            row_ids.RECORD_ID_COL,
            _ROW_KEY,
        )
    ]
    for content, instance, result, record, key in zip(*columns, strict=True):
        try:
            content_hash = ContentHash.from_prefixed_digest(content)
            instance_id = ContentHash.from_prefixed_digest(instance)
            result_id = uuid.UUID(bytes=result)
        except (TypeError, ValueError):
            keys.append(None)
            continue
        earlier = row_ids.record_id_before_node_hash(
            plan.hasher, content_hash, instance_id, result_id
        ).to_prefixed_digest()
        if not (earlier == record == key):
            keys.append(None)
            continue
        keys.append(
            (
                earlier,
                row_ids.record_id(
                    plan.hasher,
                    content_hash,
                    instance_id,
                    result_id,
                    node_hash=plan.node_hash,
                ).to_prefixed_digest(),
            )
        )
    return keys


# Stored beside an operator cache row's preimage (``operator_row_preimage``) and no
# part of it, or appended by the preimage itself.
_OPERATOR_BOOKKEEPING = (
    _ROW_KEY,
    constants.NODE_CONTENT_HASH_COL,
    constants.NODE_HASH_COL,
    row_ids.ENTRY_ID_COL,
    OPERATOR_RECORDED_AT_COL,
    constants.DATA_CONTEXT_COL,
)


def _operator_preimage(rows: pa.Table, node_hash: bytes | None) -> pa.Table:
    """The rows' key preimage with ``node_hash``, from their own stored columns."""
    content = rows[constants.NODE_CONTENT_HASH_COL].to_pylist()
    operator_rows = rows.drop(
        [name for name in _OPERATOR_BOOKKEEPING if name in rows.schema.names]
    )
    first = content[0] if content else b""
    if not isinstance(first, bytes) or len(set(content)) > 1:
        raise ValueError("rows of several content hashes, or of none")
    return operator_row_preimage(operator_rows, first, node_hash)


def _keys_of(hasher: ArrowHasherProtocol, preimage: pa.Table) -> list[bytes]:
    """Return the operator row key of each row of ``preimage``, in row order.

    Args:
        hasher: The node's Arrow hasher.
        preimage: Rows as ``operator_row_preimage`` (or its earlier form) gives them.

    Returns:
        One key per row, aligned with the rows of ``preimage``.
    """
    return [
        operator_row_key(hasher, preimage.slice(index, 1))
        for index in range(preimage.num_rows)
    ]


def _operator_keys(plan: _Plan, rows: pa.Table) -> list[tuple[bytes, bytes] | None]:
    """Each operator cache row's earlier and current ``_record_hash``.

    ``None`` for a row whose stored key is not the ``odb_v3`` key of its own
    columns (the preimage without ``__node_hash``).
    """
    if rows.num_rows == 0:
        return []
    preimage = _operator_preimage(rows, plan.node_hash_value)
    earlier = _keys_of(plan.hasher, preimage.drop([constants.NODE_HASH_COL]))
    current = _keys_of(plan.hasher, preimage)
    stored = rows[_ROW_KEY].to_pylist()
    return [
        (old, new) if old == key else None
        for old, new, key in zip(earlier, current, stored, strict=True)
    ]


def _with_node_hash(rows: pa.Table, plan: _Plan, keys: list[bytes]) -> pa.Table:
    """The rows with ``__node_hash`` after ``__node_content_hash`` and their new keys."""
    position = rows.schema.get_field_index(constants.NODE_CONTENT_HASH_COL) + 1
    rows = rows.add_column(
        position,
        pa.field(constants.NODE_HASH_COL, pa.large_binary()),
        pa.array([plan.node_hash_value] * rows.num_rows, pa.large_binary()),
    )
    key_array = pa.array(keys, rows.schema.field(_ROW_KEY).type)
    rows = rows.set_column(
        rows.schema.get_field_index(_ROW_KEY), rows.schema.field(_ROW_KEY), key_array
    )
    if plan.kind == "function":
        index = rows.schema.get_field_index(row_ids.RECORD_ID_COL)
        record_field = rows.schema.field(index)
        rows = rows.set_column(index, record_field, pa.array(keys, record_field.type))
    return rows


def _earlier_keys_of_current_rows(plan: _Plan, rows: pa.Table) -> list[bytes | None]:
    """The key each current-layout row had in the earlier layout, from its columns."""
    if plan.kind == "operator":
        if rows.num_rows == 0:
            return []
        return list(
            _keys_of(
                plan.hasher,
                _operator_preimage(rows, None).drop([constants.NODE_HASH_COL]),
            )
        )
    keys: list[bytes | None] = []
    for content, instance, result in zip(
        rows[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        rows[row_ids.INSTANCE_ID_COL].to_pylist(),
        rows[constants.DATA_RECORD_ID].to_pylist(),
        strict=True,
    ):
        if not (
            isinstance(content, bytes)
            and isinstance(instance, bytes)
            and isinstance(result, bytes)
        ):
            keys.append(None)
            continue
        try:
            keys.append(
                row_ids.record_id_before_node_hash(
                    plan.hasher,
                    ContentHash.from_prefixed_digest(content),
                    ContentHash.from_prefixed_digest(instance),
                    uuid.UUID(bytes=result),
                ).to_prefixed_digest()
            )
        except (TypeError, ValueError):
            keys.append(None)
    return keys


def _key_columns(kind: Literal["function", "operator"]) -> tuple[str, ...]:
    """Return the columns a carried row differs in from its earlier row by design.

    A function row's row key, record id and node hash; an operator row's row key
    and node hash. Every other column is compared bit for bit when an earlier row
    is matched to a current one.

    Args:
        kind: The node's kind.

    Returns:
        The column names.
    """
    if kind == "function":
        return (_ROW_KEY, row_ids.RECORD_ID_COL, constants.NODE_HASH_COL)
    return (_ROW_KEY, constants.NODE_HASH_COL)


def _note_migrated_beside(plan: _Plan, earlier: pa.Table) -> None:
    """Note the node hashes an earlier migration carried this node's earlier rows
    under: a current row of this content hash, under another node hash, whose
    columns are an earlier row's, bit for bit (``__recorded_at`` included, which a
    run of this version writes anew)."""
    current = plan.database.get_committed_records(
        plan.new_path, record_id_column=_ROW_KEY
    )
    if current is None or earlier.num_rows == 0:
        return
    content = plan.content_hash.to_prefixed_digest()
    own = plan.node_hash_value
    mask = [
        stored_content == content and stored_hash not in (own, None)
        for stored_content, stored_hash in zip(
            current[constants.NODE_CONTENT_HASH_COL].to_pylist(),
            current[constants.NODE_HASH_COL].to_pylist(),
            strict=True,
        )
    ]
    others = current.filter(pa.array(mask, pa.bool_()))
    if others.num_rows == 0:
        return
    by_earlier_key = {
        key: index for index, key in enumerate(earlier[_ROW_KEY].to_pylist())
    }
    skip = set(_key_columns(plan.kind))
    columns = [name for name in earlier.schema.names if name not in skip]
    for index, key in enumerate(_earlier_keys_of_current_rows(plan, others)):
        if key is None:
            continue
        match = by_earlier_key.get(key)
        if match is None:
            continue
        row = others.slice(index, 1)
        if not all(
            name in row.schema.names
            and _same_bits(earlier[name].slice(match, 1), row[name])
            for name in columns
        ):
            continue
        node_hash = ContentHash.from_prefixed_digest(
            others[constants.NODE_HASH_COL][index].as_py()
        ).to_string()
        plan.migrated_beside.setdefault(node_hash, set()).add(key)


def _claims(plans: list[_Plan]) -> dict[int, tuple[tuple[str, ...], int]]:
    """For each plan, the other claimants of its rows and how many rows they share."""
    sharing: dict[tuple[str, bytes], list[_Plan]] = defaultdict(list)
    for plan in plans:
        sharing[(plan.location, plan.content_hash.to_prefixed_digest())].append(plan)
    claims: dict[int, tuple[tuple[str, ...], int]] = {}
    for plan in plans:
        own = set(plan.old_keys)
        names: list[str] = []
        shared: set[bytes] = set()
        peer_hashes: set[str] = set()
        for other in sharing[(plan.location, plan.content_hash.to_prefixed_digest())]:
            if other is plan or other.node_hash_value == plan.node_hash_value:
                continue
            common = own & set(other.old_keys)
            if other.node_hash is not None:
                peer_hashes.add(other.node_hash.to_string())
            if common:
                names.append(f"{other.job}: {other.label}")
                shared |= common
        for node_hash, keys in sorted(plan.migrated_beside.items()):
            if node_hash in peer_hashes:
                continue
            common = own & keys
            if common:
                names.append(f"rows already migrated under node hash {node_hash}")
                shared |= common
        claims[id(plan)] = (tuple(names), len(shared))
    return claims


class _CheckFailed(Exception):
    """A check of a node's rows failed (the message says which)."""


def _apply(plan: _Plan, *, dry_run: bool) -> None:
    """Check the rows the current table holds under the node's keys, write the
    others, read them back and check them."""
    where = f"{plan.job}: {plan.label} ({'/'.join(plan.new_path)})"
    rows = plan.rows
    if rows is None or rows.num_rows == 0:
        plan.status = "dry run" if dry_run else "migrated"
        return
    database = plan.database
    current = database.get_committed_records(plan.new_path, record_id_column=_ROW_KEY)
    present_keys: set[bytes] = set()
    if current is not None:
        if not current.schema.equals(rows.schema, check_metadata=True):
            raise _CheckFailed(
                f"{where}: the current table's schema is not the earlier rows' with "
                f"the node hash: current {current.schema}, earlier {rows.schema}"
            )
        present_keys = set(current[_ROW_KEY].to_pylist())
        is_present = [key in present_keys for key in rows[_ROW_KEY].to_pylist()]
        present_rows = rows.filter(pa.array(is_present, pa.bool_()))
        _check_present(plan, where, present_rows, current)
        plan.present = present_rows.num_rows
        rows = rows.filter(pa.array([not p for p in is_present], pa.bool_()))
    plan.written = rows.num_rows
    if dry_run:
        plan.status = "dry run"
        return
    if rows.num_rows:
        if isinstance(database, ConnectorArrowDatabase):
            with database.spiral_write_scope():
                database.add_records(
                    plan.new_path, rows, record_id_column=_ROW_KEY, skip_duplicates=True
                )
                database.flush_batch(plan.new_path)
        else:
            database.add_records(
                plan.new_path, rows, record_id_column=_ROW_KEY, skip_duplicates=True
            )
            database.flush_batch(plan.new_path)
        _verify(plan, where, rows)
    plan.status = "migrated"


def _aligned(rows: pa.Table, stored: pa.Table) -> tuple[pa.Table, pa.Table]:
    """``rows`` and the rows of ``stored`` with their keys, both in key order."""
    keys = rows[_ROW_KEY].combine_chunks()
    back = stored.filter(pc.is_in(stored[_ROW_KEY], value_set=keys))
    order: list[tuple[str, Literal["ascending"]]] = [(_ROW_KEY, "ascending")]
    return (
        rows.take(pc.sort_indices(rows, order)),
        back.take(pc.sort_indices(back, order)),
    )


def _check_present(plan: _Plan, where: str, rows: pa.Table, current: pa.Table) -> None:
    """Check the rows the current table already holds under the node's keys.

    Each must equal the earlier row with the node hash, bit for bit (written by
    the migration), or differ from it only in the columns a run fills on its own
    (written by a run of this version).
    """
    if rows.num_rows == 0:
        return
    expected, back = _aligned(rows, current)
    if back.num_rows != expected.num_rows:
        raise _CheckFailed(f"{where}: a key the current table holds is repeated")
    run_written = set(_RUN_WRITTEN[plan.kind])
    for name in expected.schema.names:
        if name in run_written or _same_bits(expected[name], back[name]):
            continue
        raise _CheckFailed(
            f"{where}: the current table holds a row under a migrated key whose "
            f"column {name!r} differs from the earlier row"
        )


def _verify(plan: _Plan, where: str, written: pa.Table) -> None:
    """Read the written rows back from committed storage and compare every column,
    bit for bit, and the schema, metadata included."""
    stored = plan.database.get_committed_records(
        plan.new_path, record_id_column=_ROW_KEY
    )
    if stored is None:
        raise _CheckFailed(f"{where}: the table was not written")
    if not stored.schema.equals(written.schema, check_metadata=True):
        raise _CheckFailed(
            f"{where}: the schema read back is not the one written: read "
            f"{stored.schema}, written {written.schema}"
        )
    written, back = _aligned(written, stored)
    if back.num_rows != written.num_rows:
        raise _CheckFailed(
            f"{where}: {written.num_rows} rows written, {back.num_rows} read back"
        )
    for name in written.schema.names:
        if not _same_bits(written[name], back[name]):
            raise _CheckFailed(
                f"{where}: column {name!r} reads back other values than were written"
            )
    # The keys the current recipe gives, from the columns read back.
    if plan.kind == "function":
        expected = _pipeline_record_ids(plan, back)
        if expected != back[row_ids.RECORD_ID_COL].to_pylist():
            raise _CheckFailed(
                f"{where}: a record id read back is not that of its own columns"
            )
    else:
        expected = _keys_of(plan.hasher, _operator_preimage(back, plan.node_hash_value))
    if expected != back[_ROW_KEY].to_pylist():
        raise _CheckFailed(
            f"{where}: a row key read back is not that of its own columns"
        )


def _pipeline_record_ids(plan: _Plan, rows: pa.Table) -> list[bytes | None]:
    """Each pipeline row's record id, computed from its own columns."""
    ids: list[bytes | None] = []
    for content, instance, result, node_hash in zip(
        rows[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        rows[row_ids.INSTANCE_ID_COL].to_pylist(),
        rows[constants.DATA_RECORD_ID].to_pylist(),
        rows[constants.NODE_HASH_COL].to_pylist(),
        strict=True,
    ):
        if not (
            isinstance(content, bytes)
            and isinstance(instance, bytes)
            and isinstance(result, bytes)
            and (node_hash is None or isinstance(node_hash, bytes))
        ):
            ids.append(None)
            continue
        ids.append(
            row_ids.record_id(
                plan.hasher,
                ContentHash.from_prefixed_digest(content),
                ContentHash.from_prefixed_digest(instance),
                uuid.UUID(bytes=result),
                node_hash=None
                if node_hash is None
                else ContentHash.from_prefixed_digest(node_hash),
            ).to_prefixed_digest()
        )
    return ids


def _same_bits(left: pa.ChunkedArray[Any], right: pa.ChunkedArray[Any]) -> bool:
    """Whether two columns hold the same type and the same values, bit for bit."""
    return _same_array_bits(left.combine_chunks(), right.combine_chunks())


def _same_array_bits(left: pa.Array[Any], right: pa.Array[Any]) -> bool:
    """Whether two arrays hold the same type and the same values, bit for bit.

    Floats are compared through their bit patterns at every depth (in lists,
    fixed-size lists, maps, structs and the storage of an extension type), so
    ``-0.0`` differs from ``0.0``, two NaN payloads differ and a NaN equals the
    same NaN. Nulls are compared by position; a value under a null is not.
    """
    data_type = left.type
    if not data_type.equals(right.type) or len(left) != len(right):
        return False
    if isinstance(data_type, pa.ExtensionType):
        return _same_array_bits(
            left.storage,  # pyright: ignore[reportAttributeAccessIssue]  # an extension array
            right.storage,  # pyright: ignore[reportAttributeAccessIssue]  # an extension array
        )
    if not left.is_null().equals(right.is_null()):
        return False
    if pa.types.is_floating(data_type):
        width = {16: pa.int16(), 32: pa.int32(), 64: pa.int64()}[data_type.bit_width]
        return left.view(width).equals(right.view(width))
    if pa.types.is_map(data_type):
        as_list = pa.list_(pa.struct([data_type.key_field, data_type.item_field]))  # pyright: ignore[reportAttributeAccessIssue]  # a map type
        return _same_array_bits(left.view(as_list), right.view(as_list))
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        if not pa.types.is_fixed_size_list(data_type) and not pc.list_value_length(
            left
        ).equals(pc.list_value_length(right)):
            return False
        return _same_array_bits(
            left.flatten(),  # pyright: ignore[reportAttributeAccessIssue]  # a list array
            right.flatten(),  # pyright: ignore[reportAttributeAccessIssue]  # a list array
        )
    if pa.types.is_struct(data_type):
        return all(
            _same_array_bits(a, b)
            for a, b in zip(
                left.flatten(),  # pyright: ignore[reportAttributeAccessIssue]  # a struct array
                right.flatten(),  # pyright: ignore[reportAttributeAccessIssue]  # a struct array
                strict=True,
            )
        )
    return left.equals(right)
