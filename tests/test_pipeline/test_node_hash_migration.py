"""The migration assistant for the node-hash layout (ITL-2239).

The store it migrates (``fixtures/node_hash_migration``) was written by the Orcapod
release before ITL-2237 (``pdb_v2``, ``odb_v3``) from
``node_hash_migration_scenario``: two jobs that bind one source under two slot
names, so every node has one content hash and two node hashes, over two tag
columns and three data columns, with two function nodes and two logging operator
nodes each. SpiralDB runs on the fake (``fake_spiral_sdk``), seeded with the same
tables.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal, cast

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob
from orcapod.core import row_ids
from orcapod.core.nodes.operator_node import operator_row_key
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
    SQLiteConnector,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.node_hash_migration import (
    NODE_NO_OLD_TABLE,
    SKIP_KEY_NOT_REPRODUCED,
    SKIP_OTHER_DATA_CONTEXT,
    NodeHashMigrationReport,
    NodeMigration,
    UnsupportedMigrationDatabaseError,
    migrate_node_hash_layout,
)
from orcapod.system_constants import constants
from orcapod.types import CacheMode, ContentHash
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_pipeline import node_hash_migration_scenario as scenario

pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
    pytest.mark.filterwarnings("ignore::UserWarning"),
]

KEY = "__key"
ASCENDING: Literal["ascending"] = "ascending"
OLD = ("pdb_v2", "odb_v3")
NEW = ("pdb_v3", "odb_v4")
LOGGED = {"fn": "function", "fn2": "function", "sel": "operator", "keep": "operator"}
# The columns a run fills with its own time or a random id (a result id, and every
# id or source-info token that holds one).
VOLATILE_PREFIXES = ("_source_", "_input_source_")
VOLATILE = {
    KEY,
    # The release before ITL-2237 stored one row for both jobs (one record id), so
    # both claim the row the first job computed; a run of this version writes the
    # second job's own row, not computed.
    "__computed",
    "__data_id",
    "__pipeline_record_id",
    "__pipeline_instance_id",
    "__pipeline_run_id",
    "__recorded_at",
    "__pod_ts",
}


@pytest.fixture(autouse=True)
def _reset_calls() -> Iterator[None]:
    scenario.CALLS.clear()
    yield
    scenario.CALLS.clear()


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """A copy of the earlier-layout store and its two saved jobs."""
    target = tmp_path / "store"
    _ = shutil.copytree(scenario.FIXTURE, target)
    return target


def _jobs(root: Path, *slots: str) -> list[Path]:
    return [root / f"job_{slot}.json" for slot in slots or scenario.SLOTS]


def _delta(root: Path) -> DeltaTableDatabase:
    return DeltaTableDatabase(root / "db")


def _paths(database: Any, layout: str) -> list[tuple[str, ...]]:
    return sorted(p for p in database.list_table_paths() if p[-1] == layout)


def _all_rows(database: Any) -> dict[tuple[str, ...], pa.Table]:
    return {
        path: database.get_all_records(path, record_id_column=KEY)
        for path in sorted(database.list_table_paths())
    }


def _files(root: Path) -> dict[str, tuple[int, float]]:
    return {
        str(p.relative_to(root)): (p.stat().st_size, p.stat().st_mtime)
        for p in root.rglob("*")
        if p.is_file()
    }


def _bits(column: pa.ChunkedArray[Any]) -> pa.Array[Any]:
    """A column's values, a float column as its bit patterns."""
    array = column.combine_chunks()
    if pa.types.is_floating(array.type):
        return array.view({32: pa.int32(), 64: pa.int64()}[array.type.bit_width])
    return array


def _same_bits(left: pa.Table, right: pa.Table, columns: list[str]) -> None:
    for name in columns:
        assert left.schema.field(name).equals(right.schema.field(name)), name
        assert _bits(left[name]).equals(_bits(right[name])), name


def _node(report: NodeHashMigrationReport, slot: str, label: str) -> NodeMigration:
    (node,) = [
        n
        for n in report.nodes
        if n.job.endswith(f"job_{slot}.json") and n.label == label
    ]
    return node


def _of(table: pa.Table | None, column: str, value: bytes) -> pa.Table:
    assert table is not None
    return table.filter(pc.equal(table[column], pa.scalar(value, pa.large_binary())))


# ------------------------------------------------------------------- dry run


def test_the_dry_run_lists_every_table_and_count_and_writes_nothing(
    root: Path,
) -> None:
    before = _files(root)

    report = migrate_node_hash_layout(_jobs(root), _delta(root), dry_run=True)

    assert report.dry_run
    assert _files(root) == before
    assert all(_paths(_delta(root), layout) == [] for layout in NEW)
    for slot in scenario.SLOTS:
        for label, kind in LOGGED.items():
            node = _node(report, slot, label)
            assert node.kind == kind
            assert node.rows_migrated == 3
            assert node.old_table is not None and node.old_table[-1] in OLD
            assert node.new_table is not None and node.new_table[-1] in NEW
        assert _node(report, slot, "drop").skipped == NODE_NO_OLD_TABLE
    assert report.rows_migrated == 24
    assert "Dry run: nothing written. 24 rows to migrate." in report.summary()


# ------------------------------------------------------------------ migration


def test_every_row_is_carried_bit_for_bit_with_only_its_key_recomputed(
    root: Path,
) -> None:
    database = _delta(root)
    old_tables = _all_rows(database)
    old_files = {
        name: stat
        for name, stat in _files(root).items()
        if any(f"/{layout}/" in name for layout in (*OLD, "rdb_v1"))
    }

    report = migrate_node_hash_layout(_jobs(root), database)

    # The earlier tables and the result tables are unchanged, file for file.
    after = _files(root)
    assert {name: after[name] for name in old_files} == old_files
    for path, table in _all_rows(_delta(root)).items():
        if path[-1] not in NEW:
            assert table.equals(old_tables[path]), path

    for slot in scenario.SLOTS:
        for label, kind in LOGGED.items():
            node = _node(report, slot, label)
            assert node.rows_migrated == 3
            assert node.node_hash is not None and node.old_table and node.new_table
            node_hash = ContentHash.from_string(node.node_hash).to_prefixed_digest()
            new = _of(
                database.get_all_records(node.new_table, record_id_column=KEY),
                constants.NODE_HASH_COL,
                node_hash,
            )
            old = old_tables[node.old_table]
            assert new.num_rows == old.num_rows == 3
            # Paired through the ids that do not move: the instance id of a
            # pipeline row, the entry id of an operator cache row.
            pair = (
                row_ids.INSTANCE_ID_COL if kind == "function" else row_ids.ENTRY_ID_COL
            )
            old = old.take(pc.sort_indices(old, [(pair, ASCENDING)]))
            new = new.take(pc.sort_indices(new, [(pair, ASCENDING)]))
            kept = [
                n for n in old.schema.names if n not in (KEY, row_ids.RECORD_ID_COL)
            ]
            _same_bits(old, new, kept)
            assert set(new.schema.names) == set(old.schema.names) | {
                constants.NODE_HASH_COL
            }
            assert new[constants.NODE_HASH_COL].to_pylist() == [node_hash] * 3
            if kind == "function":
                expected = [
                    row_ids.record_id(
                        get_hasher(),
                        ContentHash.from_prefixed_digest(
                            row[constants.NODE_CONTENT_HASH_COL]
                        ),
                        ContentHash.from_prefixed_digest(row[row_ids.INSTANCE_ID_COL]),
                        uuid.UUID(bytes=row[constants.DATA_RECORD_ID]),
                        node_hash=ContentHash.from_prefixed_digest(node_hash),
                    ).to_prefixed_digest()
                    for row in new.to_pylist()
                ]
                assert new[row_ids.RECORD_ID_COL].to_pylist() == expected
                assert new[KEY].to_pylist() == expected
                assert set(expected).isdisjoint(old[KEY].to_pylist())
            else:
                hashed = new.drop(
                    [
                        KEY,
                        row_ids.ENTRY_ID_COL,
                        "__recorded_at",
                        constants.DATA_CONTEXT_COL,
                    ]
                )
                expected = [
                    operator_row_key(get_hasher(), hashed.slice(i, 1))
                    for i in range(new.num_rows)
                ]
                assert new[KEY].to_pylist() == expected
                assert set(expected).isdisjoint(old[KEY].to_pylist())


def get_hasher() -> Any:
    from orcapod.contexts import get_default_context

    return get_default_context().arrow_hasher


def test_migrated_rows_are_those_a_run_of_this_version_writes(
    root: Path, tmp_path: Path
) -> None:
    migrated = _delta(root)
    _ = migrate_node_hash_layout(_jobs(root), migrated)
    fresh = DeltaTableDatabase(tmp_path / "fresh")
    for slot in scenario.SLOTS:
        _ = scenario.job(fresh, slot).run()

    for layout in NEW:
        paths = _paths(migrated, layout)
        assert paths and paths == _paths(fresh, layout)
        for path in paths:
            left = migrated.get_all_records(path, record_id_column=KEY)
            right = fresh.get_all_records(path, record_id_column=KEY)
            assert left is not None and right is not None
            kept = sorted(
                n
                for n in left.schema.names
                if n not in VOLATILE and not n.startswith(VOLATILE_PREFIXES)
            )
            assert kept and constants.NODE_HASH_COL in kept
            order: list[tuple[str, Literal["ascending"]]] = [
                (n, ASCENDING) for n in kept if n != "w" and "scaled" not in n
            ]
            left = left.take(pc.sort_indices(left, order))
            right = right.take(pc.sort_indices(right, order))
            _same_bits(left, right, kept)


def test_a_loaded_job_reads_its_rows_after_the_migration(root: Path) -> None:
    for slot in scenario.SLOTS:
        before = PipelineJob.load(_jobs(root, slot)[0], _delta(root))
        assert before.nodes["fn"].get_all_records() is None

    report = migrate_node_hash_layout(_jobs(root), _delta(root))

    source_ids: dict[str, set[str]] = {label: set() for label in LOGGED}
    for slot in scenario.SLOTS:
        job = PipelineJob.load(_jobs(root, slot)[0], _delta(root))
        for label in LOGGED:
            node = job.nodes[label]
            records = node.get_all_records()
            assert records is not None and records.num_rows == 3, (slot, label)
            source_id = node.as_source().source_id
            writer_hash = _node(report, slot, label).node_hash
            assert writer_hash is not None and source_id.endswith(f":{writer_hash}")
            source_ids[label].add(source_id)
        totals = job.nodes["fn"].as_source().as_table()["total"].to_pylist()
        assert sorted(totals) == [11.5, 21.0, 33.5]
    assert all(len(ids) == len(scenario.SLOTS) for ids in source_ids.values())


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
@pytest.mark.parametrize("migrate", [True, False])
def test_a_run_after_the_migration_computes_and_writes_nothing(
    root: Path, migrate: bool, orchestrator: str
) -> None:
    """Without the migration a run calls nothing either: it rebuilds the pipeline
    rows from the stored results (the documented alternative)."""
    if migrate:
        _ = migrate_node_hash_layout(_jobs(root), _delta(root))
    migrated = {p: t.num_rows for p, t in _all_rows(_delta(root)).items()}

    for slot in scenario.SLOTS:
        job = PipelineJob.load(_jobs(root, slot)[0], _delta(root))
        job.bind(sources={slot: scenario.source()})
        for label in ("sel", "keep"):
            job.nodes[label].attach_databases(
                pipeline_database=_delta(root).at(scenario.JOB_NAME),
                cache_mode=CacheMode.LOG,
            )
        _ = job.run(
            orchestrator=SyncPipelineOrchestrator()
            if orchestrator == "sync"
            else AsyncPipelineOrchestrator()
        )

    assert scenario.CALLS == []
    counts = {p: t.num_rows for p, t in _all_rows(_delta(root)).items()}
    if migrate:
        assert counts == migrated
    else:
        assert {p[-1] for p in counts} >= set(NEW)
        assert all(counts[p] == 6 for p in counts if p[-1] in NEW)


# ------------------------------------------------------------- shared rows


def test_rows_of_a_shared_content_hash_are_claimed_for_each_job_and_reported(
    root: Path,
) -> None:
    report = migrate_node_hash_layout(_jobs(root), _delta(root))

    for slot, other in (("a", "b"), ("b", "a")):
        for label in LOGGED:
            node = _node(report, slot, label)
            assert node.claimed_from == (f"{_jobs(root, other)[0]}: {label}",)
            assert node.rows_claimed == 3
    a = _node(report, "a", "fn")
    b = _node(report, "b", "fn")
    assert a.new_table == b.new_table and a.new_table is not None
    table = _delta(root).get_all_records(a.new_table, record_id_column=KEY)
    assert table is not None
    assert sorted(
        cast("list[bytes]", table[constants.NODE_HASH_COL].to_pylist())
    ) == sorted(
        [
            ContentHash.from_string(h).to_prefixed_digest()
            for h in (a.node_hash, b.node_hash)
            if h
        ]
        * 3
    )
    assert "rows claimed from a shared content hash: 3" in report.summary()


def test_one_job_at_a_time_reports_the_rows_another_job_migrated(root: Path) -> None:
    first = migrate_node_hash_layout(_jobs(root, "a"), _delta(root))
    assert _node(first, "a", "fn").claimed_from == ()

    second = migrate_node_hash_layout(_jobs(root, "b"), _delta(root))

    node = _node(second, "b", "fn")
    assert node.rows_migrated == node.rows_claimed == 3
    assert node.claimed_from == (
        f"rows already migrated under node hash {_node(first, 'a', 'fn').node_hash}",
    )


# --------------------------------------------------------------- idempotence


def test_a_second_run_writes_nothing(root: Path) -> None:
    _ = migrate_node_hash_layout(_jobs(root), _delta(root))
    files = _files(root)

    report = migrate_node_hash_layout(_jobs(root), _delta(root))

    assert _files(root) == files
    assert report.rows_migrated == 0
    for slot in scenario.SLOTS:
        for label in LOGGED:
            assert _node(report, slot, label).rows_already_present == 3


# ----------------------------------------------------------- rows it skips


def _add_old_row(root: Path, change: dict[str, Any]) -> None:
    """Append to the earlier ``fn`` table a copy of one row with ``change``, under
    another key."""
    database = _delta(root)
    (path,) = [p for p in _paths(database, "pdb_v2") if p[1] == "combine"]
    table = database.get_all_records(path, record_id_column=KEY)
    assert table is not None
    row = table.slice(0, 1)
    for name, value in change.items():
        index = row.schema.get_field_index(name)
        row = row.set_column(
            index,
            row.schema.field(index),
            pa.array([value], row.schema.field(index).type),
        )
    row = row.set_column(
        row.schema.get_field_index(KEY),
        row.schema.field(KEY),
        pa.array([b"another key"], row.schema.field(KEY).type),
    )
    database.add_records(path, row, record_id_column=KEY)
    database.flush()


def test_rows_of_another_data_context_are_skipped_and_counted(root: Path) -> None:
    _add_old_row(root, {constants.DATA_CONTEXT_COL: "std:v0:other"})

    report = migrate_node_hash_layout(_jobs(root, "a"), _delta(root))

    node = _node(report, "a", "fn")
    assert node.rows_migrated == 3
    assert node.rows_skipped == {SKIP_OTHER_DATA_CONTEXT: 1}
    assert f"rows skipped ({SKIP_OTHER_DATA_CONTEXT}): 1" in report.summary()


def test_a_row_whose_key_is_not_its_own_is_skipped(root: Path) -> None:
    """A row whose stored record id is not the earlier recipe's over its own
    columns is not what it claims: it is never carried over."""
    _add_old_row(
        root,
        {row_ids.INSTANCE_ID_COL: b"semantic_v1:" + bytes(32)},
    )

    report = migrate_node_hash_layout(_jobs(root, "a"), _delta(root))

    node = _node(report, "a", "fn")
    assert node.rows_migrated == 3
    assert node.rows_skipped == {SKIP_KEY_NOT_REPRODUCED: 1}


def test_an_operator_row_whose_key_is_not_its_own_is_skipped(root: Path) -> None:
    database = _delta(root)
    (path,) = [p for p in _paths(database, "odb_v3") if "a5b42fb1" in p[-2]] or [
        _paths(database, "odb_v3")[0]
    ]
    table = database.get_all_records(path, record_id_column=KEY)
    assert table is not None
    row = table.slice(0, 1)
    row = row.set_column(
        row.schema.get_field_index(KEY),
        row.schema.field(KEY),
        pa.array([b"another key"], row.schema.field(KEY).type),
    )
    database.add_records(path, row, record_id_column=KEY)
    database.flush()

    report = migrate_node_hash_layout(_jobs(root, "a"), _delta(root))

    (node,) = [n for n in report.nodes if n.old_table == path]
    assert node.rows_migrated == 3
    assert node.rows_skipped == {SKIP_KEY_NOT_REPRODUCED: 1}


def test_a_node_whose_function_cannot_be_imported_is_migrated_by_its_saved_identity(
    root: Path, tmp_path: Path
) -> None:
    """The node hash comes from the saved structure and slot names, not the
    function's body: a node whose function is gone gets the same node hash."""
    importable = migrate_node_hash_layout(
        _jobs(root, "a"),
        _delta(Path(shutil.copytree(root, tmp_path / "importable"))),
        dry_run=True,
    )
    path = _jobs(root, "a")[0]
    path.write_text(
        path.read_text().replace(
            "tests.test_pipeline.node_hash_migration_scenario",
            "tests.test_pipeline.no_such_module",
        )
    )

    report = migrate_node_hash_layout([path], _delta(root))

    for label in LOGGED:
        node = _node(report, "a", label)
        assert node.rows_migrated == 3
        assert node.node_hash == _node(importable, "a", label).node_hash
    job = PipelineJob.load(path, _delta(root))
    assert job.nodes["fn"].get_all_records().num_rows == 3


# ----------------------------------------------------- unsupported databases


@pytest.mark.parametrize("kind", ["in-memory", "sqlite"])
def test_an_unsupported_database_is_refused_before_anything_is_written(
    root: Path, tmp_path: Path, kind: str
) -> None:
    database: Any = (
        InMemoryArrowDatabase()
        if kind == "in-memory"
        else ConnectorArrowDatabase(SQLiteConnector(str(tmp_path / "db.sqlite")))
    )
    files = _files(root)

    with pytest.raises(UnsupportedMigrationDatabaseError, match="Delta Lake"):
        _ = migrate_node_hash_layout(_jobs(root), database)

    assert _files(root) == files


# ------------------------------------------------------------------- SpiralDB


def _seed_spiral(root: Path) -> ConnectorArrowDatabase:
    """A writable SpiralDB database (on the fake) holding the fixture's tables."""
    source = _delta(root)
    target = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "d", writable=True))
    with target.spiral_write_scope():
        for path, table in _all_rows(source).items():
            target.add_records(path, table, record_id_column=KEY)
        target.flush()
    return target


def test_spiraldb_is_migrated_as_delta_is(root: Path, tmp_path: Path) -> None:
    _ = migrate_node_hash_layout(_jobs(root), _delta(root))
    delta_tables = {p: t for p, t in _all_rows(_delta(root)).items() if p[-1] in NEW}

    with fake.install(tmp_path / "spiral"):
        spiral = _seed_spiral(Path(scenario.FIXTURE))
        seeded = _all_rows(spiral)

        dry = migrate_node_hash_layout(_jobs(root), spiral, dry_run=True)
        assert dry.rows_migrated == 24
        assert _all_rows(spiral).keys() == seeded.keys()

        report = migrate_node_hash_layout(_jobs(root), spiral)
        assert report.rows_migrated == 24
        tables = _all_rows(spiral)
        for path, table in seeded.items():
            assert tables[path].equals(table), path
        spiral_tables = {p: t for p, t in tables.items() if p[-1] in NEW}
        assert spiral_tables.keys() == delta_tables.keys()
        for path, table in spiral_tables.items():
            expected = delta_tables[path]
            order: list[tuple[str, Literal["ascending"]]] = [(KEY, ASCENDING)]
            table = table.take(pc.sort_indices(table, order))
            expected = expected.take(pc.sort_indices(expected, order))
            _same_bits(table, expected, sorted(expected.schema.names))

        again = migrate_node_hash_layout(_jobs(root), spiral)
        assert again.rows_migrated == 0
        assert {p: t.num_rows for p, t in _all_rows(spiral).items()} == {
            p: t.num_rows for p, t in tables.items()
        }


def test_a_plain_spiraldb_connector_is_refused(root: Path, tmp_path: Path) -> None:
    with fake.install(tmp_path / "spiral"):
        database = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "d"))
        with pytest.raises(UnsupportedMigrationDatabaseError):
            _ = migrate_node_hash_layout(_jobs(root), database)


# ------------------------------------------------------------------------ CLI


def test_the_command_migrates_the_databases_the_saved_jobs_name(root: Path) -> None:
    command = [
        sys.executable,
        "-W",
        "ignore",
        "-m",
        "orcapod.cli",
        "migrate-node-hash",
        "job_a.json",
        "job_b.json",
    ]
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).parents[2])}

    dry = subprocess.run(
        [*command, "--dry-run"], cwd=root, env=env, capture_output=True, text=True
    )
    assert dry.returncode == 0, dry.stderr
    assert "24 rows to migrate" in dry.stdout
    assert _paths(_delta(root), "pdb_v3") == []

    done = subprocess.run(command, cwd=root, env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert "Migration done. 24 rows migrated." in done.stdout
    assert len(_paths(_delta(root), "pdb_v3")) == 2
