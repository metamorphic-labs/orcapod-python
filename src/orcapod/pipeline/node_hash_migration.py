"""Carry stored pipeline and operator-cache rows into the node-hash layout (ITL-2239).

ITL-2237 stores, on every function pipeline row and every operator cache row, the
node hash of the node that wrote it (``__node_hash``), and moves the layouts from
``pdb_v2`` to ``pdb_v3`` and from ``odb_v3`` to ``odb_v4``. A table at the earlier
layout is never read as current, so a job's stored rows are not seen after the
upgrade until they are carried over or rebuilt.

A row's node hash cannot be read from the row: it comes from the pipeline's
structure and slot names. So the assistant works from saved jobs. For each
function and operator node of each job it computes the node hash, reads the rows of
the earlier table that hold the node's saved run content hash, and writes them, with
the node hash, into the current table. Every stored value stays as it was; only the
row key is computed again under the current recipe, because the node hash is part
of it: the record id (``__pipeline_record_id``) of a pipeline row, the
``_record_hash`` of an operator cache row. Entry ids, instance ids, result ids and
every other value are carried bit for bit, and the assistant checks this after
writing, by reading the written rows back.

Rows that two jobs bound to the same sources under other slot names share (one
content hash) cannot be told apart: the assistant claims them for every job it is
given that reads them, writes them under each one's node hash, and reports that it
did.

Only Delta Lake databases and writable SpiralDB databases are supported. The
assistant never deletes or changes a table of the earlier layout and never reads or
writes a result table (``rdb_v1``). A second run writes nothing new.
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
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import (
    OPERATOR_RECORDED_AT_COL,
    OperatorJobNode,
    operator_row_key,
)
from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
from orcapod.databases.delta_lake_databases import DeltaTableDatabase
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
# Why a node is not migrated.
NODE_NO_OLD_TABLE = "no table at the earlier layout"
NODE_NO_NODE_HASH = "its node hash is undefined (it follows a custom operator)"
NODE_NO_RUN = "no saved run content hash (never run, or an unbound source)"
NODE_NO_DATABASE = "no pipeline database attached"


class UnsupportedMigrationDatabaseError(ValueError):
    """The database is not a Delta Lake or writable SpiralDB database."""


class NodeHashMigrationVerificationError(RuntimeError):
    """A migrated row read back differs from what was written."""


@dataclass(frozen=True)
class NodeMigration:
    """What the assistant did, or would do on a dry run, for one node.

    Attributes:
        job: The saved job file the node comes from.
        label: The node's label.
        kind: ``"function"`` (a pipeline table) or ``"operator"`` (a cache table).
        node_hash: The node hash written on the node's rows, as text.
        old_table: The table at the earlier layout, from the root of the
            database; ``None`` for a node skipped before it was looked for.
        new_table: The table at the current layout, from the root of the database.
        rows_migrated: Rows written (on a dry run: rows that would be written).
        rows_already_present: Rows the current table already holds.
        rows_skipped: Rows not carried over, by reason.
        claimed_from: Other given nodes (``job: label``) whose rows share this
            node's content hash at the same table and have another node hash.
        rows_claimed: The migrated rows shared that way.
        skipped: Why the whole node was skipped, or ``None``.
    """

    job: str
    label: str
    kind: Literal["function", "operator"]
    node_hash: str | None = None
    old_table: tuple[str, ...] | None = None
    new_table: tuple[str, ...] | None = None
    rows_migrated: int = 0
    rows_already_present: int = 0
    rows_skipped: Mapping[str, int] = field(default_factory=dict)
    claimed_from: tuple[str, ...] = ()
    rows_claimed: int = 0
    skipped: str | None = None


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
        lines = [
            ("Dry run: nothing written." if self.dry_run else "Migration done.")
            + f" {self.rows_migrated} rows {verb}."
        ]
        for node in self.nodes:
            lines.append(f"{node.job}: {node.label} ({node.kind})")
            if node.skipped is not None:
                lines.append(f"  skipped: {node.skipped}")
                continue
            lines.append(f"  from {'/'.join(node.old_table or ())}")
            lines.append(f"  to   {'/'.join(node.new_table or ())}")
            lines.append(
                f"  rows {verb}: {node.rows_migrated}; already present: "
                f"{node.rows_already_present}"
            )
            for reason, count in sorted(node.rows_skipped.items()):
                lines.append(f"  rows skipped ({reason}): {count}")
            if node.claimed_from:
                lines.append(
                    f"  rows claimed from a shared content hash: {node.rows_claimed} "
                    f"(also read by {', '.join(node.claimed_from)})"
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
    node_hash: ContentHash
    content_hash: ContentHash
    data_context_key: str
    hasher: ArrowHasherProtocol
    old_path: tuple[str, ...]
    new_path: tuple[str, ...]
    location: str
    rows: pa.Table | None = None
    already_present: int = 0
    skipped: dict[str, int] = field(default_factory=dict)
    # Node hashes the current table already holds this content hash's rows under,
    # other than this node's: a job migrated before, which reads the same rows.
    migrated_beside: set[str] = field(default_factory=set)


def migrate_node_hash_layout(
    jobs: str | Path | Sequence[str | Path],
    database: ArrowDatabaseProtocol | None = None,
    *,
    result_database: ArrowDatabaseProtocol | None = None,
    dry_run: bool = False,
) -> NodeHashMigrationReport:
    """Carry a job's stored rows from ``pdb_v2`` / ``odb_v3`` into the current layout.

    Each saved job is loaded in full. A node's node hash comes from the saved
    structure and slot names, so a node whose function cannot be imported is
    migrated too; a node whose node hash is undefined (one after a custom
    operator) is skipped and reported. For each function and operator
    node, the rows of the earlier table that hold the node's saved run content hash
    and the job's data context are written into the current table with the node's
    node hash, under the row key the current recipe gives. Rows the current table
    already holds are left as they are. After writing, every written row is read
    back and compared with what was written.

    Args:
        jobs: The saved job file, or several. Give every job that shares the
            database: rows that two of them share are written for each.
        database: The pipeline database, in place of the saved one (as for
            ``PipelineJob.load``).
        result_database: The result database, in place of the saved one. It is
            never read or written by the migration.
        dry_run: Compute and report what would be written, and write nothing.

    Returns:
        The per-node report.

    Raises:
        UnsupportedMigrationDatabaseError: A job's pipeline database is neither a
            Delta Lake nor a writable SpiralDB database; raised before anything is
            written.
        NodeHashMigrationVerificationError: A row read back differs from what was
            written. The earlier tables are unchanged.
    """
    from orcapod.pipeline.job import PipelineJob

    paths = [jobs] if isinstance(jobs, (str, Path)) else list(jobs)
    if database is not None:
        # Before a load, which attaches it to every node and can refuse it there.
        require_supported_database(database)
    plans: list[_Plan] = []
    entries: list[NodeMigration | _Plan] = []
    for path in paths:
        job = PipelineJob.load(path, database, result_database=result_database)
        for entry in _plan_job(str(path), job):
            entries.append(entry)
            if isinstance(entry, _Plan):
                plans.append(entry)

    # Nodes of the given jobs that read one table's rows of one content hash under
    # different node hashes: each claims the shared rows.
    sharing: dict[tuple[str, bytes], list[_Plan]] = defaultdict(list)
    for plan in plans:
        sharing[(plan.location, plan.content_hash.to_prefixed_digest())].append(plan)

    for plan in plans:
        _select_rows(plan)

    if not dry_run:
        for plan in plans:
            _write(plan)

    report: list[NodeMigration] = []
    for entry in entries:
        if isinstance(entry, NodeMigration):
            report.append(entry)
            continue
        others = tuple(
            f"{other.job}: {other.label}"
            for other in sharing[
                (entry.location, entry.content_hash.to_prefixed_digest())
            ]
            if other.node_hash != entry.node_hash
        ) + tuple(
            f"rows already migrated under node hash {node_hash}"
            for node_hash in sorted(entry.migrated_beside)
        )
        migrated = 0 if entry.rows is None else entry.rows.num_rows
        report.append(
            NodeMigration(
                job=entry.job,
                label=entry.label,
                kind=entry.kind,
                node_hash=entry.node_hash.to_string(),
                old_table=tuple(entry.database.base_path) + entry.old_path,
                new_table=tuple(entry.database.base_path) + entry.new_path,
                rows_migrated=migrated,
                rows_already_present=entry.already_present,
                rows_skipped=dict(entry.skipped),
                claimed_from=others,
                rows_claimed=migrated if others else 0,
            )
        )
    return NodeHashMigrationReport(dry_run=dry_run, nodes=tuple(report))


def _plan_job(path: str, job: PipelineJob) -> Iterable[NodeMigration | _Plan]:
    """Yield each function and operator node's plan, or why it is skipped."""
    for label, node in sorted(job.nodes.items()):
        if isinstance(node, FunctionJobNode):
            kind: Literal["function", "operator"] = "function"
            old_layout, new_layout = (
                PREVIOUS_PIPELINE_LAYOUT,
                PIPELINE_DB_SCHEMA_VERSION,
            )
        elif isinstance(node, OperatorJobNode):
            kind = "operator"
            old_layout, new_layout = (
                PREVIOUS_OPERATOR_LAYOUT,
                OPERATOR_DB_SCHEMA_VERSION,
            )
        else:
            continue
        database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # the node's own pipeline database
        if database is None:
            yield NodeMigration(path, label, kind, skipped=NODE_NO_DATABASE)
            continue
        require_supported_database(database)
        node_hash = node._stored_view_node_hash()  # pyright: ignore[reportPrivateUsage]  # the node hash a run writes on its rows
        if node_hash is None:
            yield NodeMigration(path, label, kind, skipped=NODE_NO_NODE_HASH)
            continue
        content_hash = node._stored_run_content_hash  # pyright: ignore[reportPrivateUsage]  # the saved run's content hash, which its rows hold
        if content_hash is None:
            yield NodeMigration(
                path, label, kind, node_hash=node_hash.to_string(), skipped=NODE_NO_RUN
            )
            continue
        base = tuple(node.node_identity_path)
        old_path, new_path = base + (old_layout,), base + (new_layout,)
        if database.get_table_schema(old_path) is None:
            yield NodeMigration(
                path,
                label,
                kind,
                node_hash=node_hash.to_string(),
                old_table=tuple(database.base_path) + old_path,
                new_table=tuple(database.base_path) + new_path,
                skipped=NODE_NO_OLD_TABLE,
            )
            continue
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
        )


def _location(database: Any, path: tuple[str, ...]) -> str:
    """A text naming one table of one database, for telling shared tables apart."""
    return json.dumps(
        [database.to_config(), list(database.base_path), list(path)],
        sort_keys=True,
        default=str,
    )


def _select_rows(plan: _Plan) -> None:
    """Find the node's rows in the earlier table and build them in the new layout."""
    old = plan.database.get_all_records(plan.old_path, record_id_column=_ROW_KEY)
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
    in_context = pa.array(
        [
            value == plan.data_context_key
            for value in own[constants.DATA_CONTEXT_COL].to_pylist()
        ],
        pa.bool_(),
    )
    other_context = in_context.to_pylist().count(False)
    if other_context:
        plan.skipped[SKIP_OTHER_DATA_CONTEXT] = other_context
    own = own.filter(in_context)

    new_keys = (
        _pipeline_keys(plan, own)
        if plan.kind == "function"
        else _operator_keys(plan, own)
    )
    reproduced = [key is not None for key in new_keys]
    not_reproduced = reproduced.count(False)
    if not_reproduced:
        plan.skipped[SKIP_KEY_NOT_REPRODUCED] = not_reproduced
    keep = pa.array(reproduced, pa.bool_())
    own = own.filter(keep)
    new_keys = [key for key in new_keys if key is not None]

    rows = _with_node_hash(own, plan.node_hash, new_keys, plan.kind)
    present = _stored_keys(plan)
    new_row = [key not in present for key in new_keys]
    plan.already_present = new_row.count(False)
    plan.rows = rows.filter(pa.array(new_row, pa.bool_()))


def _pipeline_keys(plan: _Plan, rows: pa.Table) -> list[bytes | None]:
    """Each pipeline row's record id under the current recipe.

    ``None`` for a row whose stored key is not the ``pdb_v2`` record id of its own
    columns.
    """
    keys: list[bytes | None] = []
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
            row_ids.record_id(
                plan.hasher,
                content_hash,
                instance_id,
                result_id,
                node_hash=plan.node_hash,
            ).to_prefixed_digest()
        )
    return keys


# Stored beside an operator cache row's key and no part of it.
_OPERATOR_UNHASHED = (
    _ROW_KEY,
    row_ids.ENTRY_ID_COL,
    OPERATOR_RECORDED_AT_COL,
    constants.DATA_CONTEXT_COL,
)


def _operator_keys(plan: _Plan, rows: pa.Table) -> list[bytes | None]:
    """Each operator cache row's ``_record_hash`` under the current recipe.

    ``None`` for a row whose stored key is not the ``odb_v3`` key of its own
    columns.
    """
    hashed = rows.drop(
        [name for name in _OPERATOR_UNHASHED if name in rows.schema.names]
    )
    with_node_hash = hashed.append_column(
        pa.field(constants.NODE_HASH_COL, pa.large_binary()),
        pa.array(
            [plan.node_hash.to_prefixed_digest()] * rows.num_rows, pa.large_binary()
        ),
    )
    stored = rows[_ROW_KEY].to_pylist()
    keys: list[bytes | None] = []
    for index in range(rows.num_rows):
        if operator_row_key(plan.hasher, hashed.slice(index, 1)) != stored[index]:
            keys.append(None)
            continue
        keys.append(operator_row_key(plan.hasher, with_node_hash.slice(index, 1)))
    return keys


def _with_node_hash(
    rows: pa.Table,
    node_hash: ContentHash,
    keys: list[bytes],
    kind: Literal["function", "operator"],
) -> pa.Table:
    """The rows with ``__node_hash`` after ``__node_content_hash`` and their new keys."""
    position = rows.schema.get_field_index(constants.NODE_CONTENT_HASH_COL) + 1
    rows = rows.add_column(
        position,
        pa.field(constants.NODE_HASH_COL, pa.large_binary()),
        pa.array([node_hash.to_prefixed_digest()] * rows.num_rows, pa.large_binary()),
    )
    key_array = pa.array(keys, rows.schema.field(_ROW_KEY).type)
    rows = rows.set_column(
        rows.schema.get_field_index(_ROW_KEY), rows.schema.field(_ROW_KEY), key_array
    )
    if kind == "function":
        index = rows.schema.get_field_index(row_ids.RECORD_ID_COL)
        record_field = rows.schema.field(index)
        rows = rows.set_column(index, record_field, pa.array(keys, record_field.type))
    return rows


def _stored_keys(plan: _Plan) -> set[bytes]:
    """The row keys the current table holds; empty when it does not exist.

    Also notes the other node hashes the table holds rows of this node's content
    hash under (``_Plan.migrated_beside``).
    """
    table = plan.database.get_all_records(plan.new_path, record_id_column=_ROW_KEY)
    if table is None:
        return set()
    content = plan.content_hash.to_prefixed_digest()
    own_hash = plan.node_hash.to_prefixed_digest()
    for stored_content, stored_node_hash in zip(
        table[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        table[constants.NODE_HASH_COL].to_pylist(),
        strict=True,
    ):
        if stored_content == content and stored_node_hash not in (own_hash, None):
            plan.migrated_beside.add(
                ContentHash.from_prefixed_digest(stored_node_hash).to_string()
            )
    return set(table[_ROW_KEY].to_pylist())


def _write(plan: _Plan) -> None:
    """Write the node's rows, then read them back and compare."""
    rows = plan.rows
    if rows is None or rows.num_rows == 0:
        return
    database = plan.database
    if isinstance(database, ConnectorArrowDatabase):
        with database.spiral_write_scope():
            database.add_records(
                plan.new_path, rows, record_id_column=_ROW_KEY, skip_duplicates=True
            )
            database.flush()
    else:
        database.add_records(
            plan.new_path, rows, record_id_column=_ROW_KEY, skip_duplicates=True
        )
        database.flush()
    _verify(plan, rows)


def _verify(plan: _Plan, written: pa.Table) -> None:
    """Read the written rows back and compare every column, bit for bit."""
    stored = plan.database.get_all_records(plan.new_path, record_id_column=_ROW_KEY)
    where = f"{plan.job}: {plan.label} ({'/'.join(plan.new_path)})"
    if stored is None:
        raise NodeHashMigrationVerificationError(f"{where}: the table was not written")
    keys = written[_ROW_KEY]
    back = stored.filter(pc.is_in(stored[_ROW_KEY], value_set=keys.combine_chunks()))
    if back.num_rows != written.num_rows:
        raise NodeHashMigrationVerificationError(
            f"{where}: {written.num_rows} rows written, {back.num_rows} read back"
        )
    order_written = pc.sort_indices(written, [(_ROW_KEY, "ascending")])
    order_back = pc.sort_indices(back, [(_ROW_KEY, "ascending")])
    written = written.take(order_written)
    back = back.take(order_back)
    missing = sorted(set(written.schema.names) - set(back.schema.names))
    if missing:
        raise NodeHashMigrationVerificationError(
            f"{where}: columns {missing} not read back"
        )
    for name in written.schema.names:
        if not _same_bits(written[name], back[name]):
            raise NodeHashMigrationVerificationError(
                f"{where}: column {name!r} reads back other values than were written"
            )
    # The ids the current recipe gives, from the columns read back.
    if plan.kind == "function":
        expected = _pipeline_record_ids(plan, back)
        if expected != back[row_ids.RECORD_ID_COL].to_pylist():
            raise NodeHashMigrationVerificationError(
                f"{where}: a record id read back is not that of its own columns"
            )
    else:
        hashed = back.drop(
            [name for name in _OPERATOR_UNHASHED if name in back.schema.names]
        )
        expected = [
            operator_row_key(plan.hasher, hashed.slice(index, 1))
            for index in range(back.num_rows)
        ]
        if expected != back[_ROW_KEY].to_pylist():
            raise NodeHashMigrationVerificationError(
                f"{where}: a row key read back is not that of its own columns"
            )


def _pipeline_record_ids(plan: _Plan, rows: pa.Table) -> list[bytes]:
    """Each pipeline row's record id, computed from its own columns."""
    return [
        row_ids.record_id(
            plan.hasher,
            ContentHash.from_prefixed_digest(_stored_bytes(content)),
            ContentHash.from_prefixed_digest(_stored_bytes(instance)),
            uuid.UUID(bytes=_stored_bytes(result)),
            node_hash=ContentHash.from_prefixed_digest(_stored_bytes(node_hash)),
        ).to_prefixed_digest()
        for content, instance, result, node_hash in zip(
            rows[constants.NODE_CONTENT_HASH_COL].to_pylist(),
            rows[row_ids.INSTANCE_ID_COL].to_pylist(),
            rows[constants.DATA_RECORD_ID].to_pylist(),
            rows[constants.NODE_HASH_COL].to_pylist(),
            strict=True,
        )
    ]


def _stored_bytes(value: object) -> bytes:
    """A binary value read back; a null or other value fails the verification."""
    if not isinstance(value, bytes):
        raise NodeHashMigrationVerificationError(
            f"a binary id column reads back {value!r}"
        )
    return value


def _same_bits(left: pa.ChunkedArray[Any], right: pa.ChunkedArray[Any]) -> bool:
    """Whether two columns hold the same type and the same values, bit for bit.

    A float column is compared through its bit patterns, so ``-0.0`` differs from
    ``0.0`` and two NaN payloads differ; every other column by Arrow equality.
    """
    left_array, right_array = left.combine_chunks(), right.combine_chunks()
    if not left_array.type.equals(right_array.type):
        return False
    if pa.types.is_floating(left_array.type):
        width = {16: pa.int16(), 32: pa.int32(), 64: pa.int64()}[
            left_array.type.bit_width
        ]
        return left_array.view(width).equals(right_array.view(width))
    return left_array.equals(right_array)
