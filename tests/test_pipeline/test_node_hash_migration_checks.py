"""What the node-hash migration refuses, attributes and checks (ITL-2239, review of PR 764).

Each store here was written by the Orcapod release before ITL-2237
(``node_hash_migration_scenario.write_fixture`` and ``write_further_fixtures``).
The migration's result is compared with what a run of this version writes over the
same earlier store: a run finds every result in the result stores and calls
nothing, so its rows hold the same ids and source info tokens, and differ only in
what a run fills on its own (recording time, run id, ``__computed``).
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob
from orcapod.core.sources import CSVSource
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import TableListingNotSupportedError
from orcapod.pipeline import serialization
from orcapod.pipeline.node_hash_migration import (
    NODE_NO_OLD_TABLE,
    SKIP_NOT_TRACED,
    NodeHashMigrationError,
    NodeHashMigrationReport,
    NodeHashMigrationVerificationError,
    NodeMigration,
    _same_array_bits,  # pyright: ignore[reportPrivateUsage]  # the bitwise rule itself
    migrate_node_hash_layout,
)
from orcapod.system_constants import constants
from orcapod.types import CacheMode, ContentHash
from tests.test_pipeline import node_hash_migration_scenario as scenario

pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
    pytest.mark.filterwarnings("ignore::UserWarning"),
]

KEY = "__key"
NEW = ("pdb_v3", "odb_v4")
LOGGED = ("fn", "fn2", "keep", "sel")
# What a run fills on its own, and the migration carries from the earlier row.
RUN_WRITTEN = ("__recorded_at", "__pipeline_run_id", "__computed")


@pytest.fixture(autouse=True)
def _reset_calls() -> Iterator[None]:
    scenario.CALLS.clear()
    yield
    scenario.CALLS.clear()


def _copy(fixture: Path, target: Path) -> Path:
    return Path(shutil.copytree(fixture, target))


def _files(root: Path) -> dict[str, tuple[int, float]]:
    return {
        str(p.relative_to(root)): (p.stat().st_size, p.stat().st_mtime)
        for p in root.rglob("*")
        if p.is_file()
    }


def _new_tables(database: Any) -> dict[tuple[str, ...], pa.Table]:
    return {
        path: database.get_committed_records(path, record_id_column=KEY)
        for path in sorted(database.list_table_paths())
        if path[-1] in NEW
    }


def _node(report: NodeHashMigrationReport, job: str, label: str) -> NodeMigration:
    (node,) = [n for n in report.nodes if Path(n.job).name == job and n.label == label]
    return node


def _same_tables(
    migrated: dict[tuple[str, ...], pa.Table],
    fresh: dict[tuple[str, ...], pa.Table],
    *,
    ignore: tuple[str, ...] = RUN_WRITTEN,
) -> None:
    """Every table holds the same rows under the same keys, bit for bit, with the
    same schema (column order, nullability and metadata included), except the
    ignored columns."""
    assert migrated.keys() == fresh.keys() and migrated
    order: list[tuple[str, Literal["ascending"]]] = [(KEY, "ascending")]
    for path, left in migrated.items():
        right = fresh[path]
        assert left.schema.equals(right.schema, check_metadata=True), path
        assert left.num_rows == right.num_rows, path
        left = left.take(pc.sort_indices(left, order))
        right = right.take(pc.sort_indices(right, order))
        for name in left.schema.names:
            if name in ignore:
                continue
            assert _same_array_bits(
                left[name].combine_chunks(), right[name].combine_chunks()
            ), (path, name)


def _run_shared(root: Path, *slots: str) -> None:
    """Run the shared-store jobs with this version, over the earlier store."""
    database = DeltaTableDatabase(root / "db")
    for slot in slots:
        job = PipelineJob.load(root / f"job_{slot}.json", database)
        job.bind(sources={slot: scenario.source()})
        for label in ("sel", "keep"):
            job.nodes[label].attach_databases(
                pipeline_database=database.at(scenario.JOB_NAME),
                cache_mode=CacheMode.LOG,
            )
        _ = job.run()
    assert scenario.CALLS == []


# ---------------------------------------------- one result store per job (P1)


def _run_separate(root: Path) -> None:
    for slot in scenario.SLOTS:
        job = PipelineJob.load(root / f"job_{slot}.json")
        job.bind(sources={slot: scenario.source()})
        for label in ("sel", "keep"):
            job.nodes[label].attach_databases(
                pipeline_database=DeltaTableDatabase(root / "db").at(scenario.JOB_NAME),
                cache_mode=CacheMode.LOG,
            )
        _ = job.run()
    assert scenario.CALLS == []


def test_jobs_with_their_own_result_stores_get_only_their_own_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The earlier shared tables hold six rows per node, three of each job (the
    two jobs computed their results apart). Each job gets its own three: what a
    run of this version writes, row for row, ids and source info tokens included."""
    migrated = _copy(scenario.SEPARATE_FIXTURE, tmp_path / "migrated")
    fresh = _copy(scenario.SEPARATE_FIXTURE, tmp_path / "fresh")

    monkeypatch.chdir(migrated)
    report = migrate_node_hash_layout(["job_a.json", "job_b.json"])
    for job in ("job_a.json", "job_b.json"):
        for label in LOGGED:
            node = _node(report, job, label)
            assert node.status == "migrated"
            assert node.rows_migrated == 3, (job, label)
            assert node.rows_skipped == {SKIP_NOT_TRACED: 3}, (job, label)
            assert node.claimed_from == ()
    for slot in scenario.SLOTS:
        job = PipelineJob.load(f"job_{slot}.json")
        for label in LOGGED:
            records = job.nodes[label].get_all_records()
            assert records is not None and records.num_rows == 3, (slot, label)
        totals = job.nodes["sel"].get_all_records()
        assert totals is not None
        assert sorted(totals["total"].to_pylist()) == [11.5, 21.0, 33.5]
    migrated_tables = _new_tables(DeltaTableDatabase(migrated / "db"))

    monkeypatch.chdir(fresh)
    _run_separate(fresh)
    _same_tables(migrated_tables, _new_tables(DeltaTableDatabase(fresh / "db")))


def test_a_row_naming_another_jobs_result_is_not_carried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Migrated alone, a job still gets only its own rows: the others are counted
    as not traced, never claimed."""
    root = _copy(scenario.SEPARATE_FIXTURE, tmp_path / "store")
    monkeypatch.chdir(root)

    report = migrate_node_hash_layout("job_b.json")

    for label in LOGGED:
        node = _node(report, "job_b.json", label)
        assert node.rows_migrated == 3
        assert node.rows_skipped == {SKIP_NOT_TRACED: 3}
    assert "it names a function result this job's result stores" in report.summary()


# ---------------------------------------------------- one result store (best effort)


def test_one_result_store_gives_a_fresh_runs_ids_and_tokens_and_keeps_computed(
    tmp_path: Path,
) -> None:
    """Both jobs read one result store: the earlier tables hold one row per entry,
    which both claim. Every id and source info token equals a run of this
    version's; ``__computed`` keeps the stored value, ``True`` for both jobs, where
    a run records ``False`` (documented, best effort)."""
    migrated = _copy(scenario.FIXTURE, tmp_path / "migrated")
    fresh = _copy(scenario.FIXTURE, tmp_path / "fresh")
    _ = migrate_node_hash_layout(
        [migrated / "job_a.json", migrated / "job_b.json"],
        DeltaTableDatabase(migrated / "db"),
    )
    _run_shared(fresh, *scenario.SLOTS)

    left = _new_tables(DeltaTableDatabase(migrated / "db"))
    right = _new_tables(DeltaTableDatabase(fresh / "db"))
    _same_tables(left, right)
    for path, table in left.items():
        if path[-1] == "pdb_v3":
            assert table["__computed"].to_pylist() == [True] * 6
            assert right[path]["__computed"].to_pylist() == [False] * 6


# ------------------------------------------------------------- the flush (P1)


def test_only_the_migrated_tables_are_committed(tmp_path: Path) -> None:
    """A write pending on the database handle (to an earlier table and to a result
    table) stays pending: the migration commits its own tables only, and reads
    committed rows only."""
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    database = DeltaTableDatabase(root / "db")
    paths = sorted(database.list_table_paths())
    (old,) = [p for p in paths if p[-1] == "pdb_v2" and p[1] == "combine"]
    (result,) = [p for p in paths if p[-1] == "rdb_v1" and p[2] == "combine"]
    for path in (old, result):
        table = database.get_committed_records(path, record_id_column=KEY)
        assert table is not None
        row = table.slice(0, 1).set_column(
            0,
            table.schema.field(KEY),
            pa.array([b"pending"], table.schema.field(KEY).type),
        )
        database.add_records(path, row, record_id_column=KEY)

    report = migrate_node_hash_layout(
        [root / "job_a.json", root / "job_b.json"], database
    )

    assert report.rows_migrated == 24
    for path in (old, result):
        committed = database.get_committed_records(path, record_id_column=KEY)
        visible = database.get_all_records(path, record_id_column=KEY)
        assert committed is not None and visible is not None
        assert (committed.num_rows, visible.num_rows) == (3, 4), path
    reopened = DeltaTableDatabase(root / "db")
    for path in (old, result):
        table = reopened.get_committed_records(path, record_id_column=KEY)
        assert table is not None and table.num_rows == 3


# -------------------------------------------------- nested floats, resume (P1)


def test_a_nested_nan_and_negative_zero_are_carried_and_checked(
    tmp_path: Path,
) -> None:
    """A ``Batch`` over a NaN and a ``-0.0`` stores one row of float lists. It is
    carried, checked bit for bit, and equals a run of this version's row."""
    migrated = _copy(scenario.NESTED_FIXTURE, tmp_path / "migrated")
    fresh = _copy(scenario.NESTED_FIXTURE, tmp_path / "fresh")

    report = migrate_node_hash_layout(
        migrated / "job.json", DeltaTableDatabase(migrated / "db")
    )

    node = _node(report, "job.json", "batch")
    assert (node.status, node.rows_migrated) == ("migrated", 1)
    again = migrate_node_hash_layout(
        migrated / "job.json", DeltaTableDatabase(migrated / "db")
    )
    node = _node(again, "job.json", "batch")
    assert (node.status, node.rows_migrated, node.rows_already_present) == (
        "migrated",
        0,
        1,
    )

    database = DeltaTableDatabase(fresh / "db")
    job = PipelineJob.load(fresh / "job.json", database)
    job.bind(sources={"floats": scenario.nested_source()})
    job.nodes["batch"].attach_databases(
        pipeline_database=database.at("nested"), cache_mode=CacheMode.LOG
    )
    _ = job.run()
    left = _new_tables(DeltaTableDatabase(migrated / "db"))
    _same_tables(left, _new_tables(DeltaTableDatabase(fresh / "db")))
    (table,) = left.values()
    assert str(table["w"].to_pylist()) == "[[nan, -0.0]]"


@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        ([[float("nan"), -0.0]], [[float("nan"), -0.0]], True),
        ([[float("nan"), -0.0]], [[float("nan"), 0.0]], False),
        ([[[-0.0]], None], [[[-0.0]], None], True),
        ([[[-0.0]], None], [[[0.0]], None], False),
        ([{"a": -0.0, "b": [1.0]}], [{"a": -0.0, "b": [1.0]}], True),
        ([{"a": -0.0, "b": [1.0]}], [{"a": 0.0, "b": [1.0]}], False),
    ],
)
def test_the_bitwise_rule_holds_at_every_depth(
    left: list[Any], right: list[Any], same: bool
) -> None:
    assert _same_array_bits(pa.array(left), pa.array(right)) is same


def test_the_bitwise_rule_holds_in_maps_and_tells_nan_payloads_apart() -> None:
    kind = pa.map_(pa.large_string(), pa.float64())
    nan = pa.array([float("nan")], pa.float64())
    other_nan = pa.array([0x7FF8000000000001], pa.int64()).view(pa.float64())
    assert _same_array_bits(
        pa.array([[("k", float("nan"))]], kind), pa.array([[("k", float("nan"))]], kind)
    )
    assert not _same_array_bits(
        pa.array([[("k", -0.0)]], kind), pa.array([[("k", 0.0)]], kind)
    )
    assert not _same_array_bits(nan, other_nan)


def _tamper(root: Path, job: str, label: str) -> None:
    """Write, ahead of the migration, a wrong row under one of a node's migrated
    keys: the earlier row with another ``x``."""
    scratch = _copy(root, root.parent / f"{root.name}-scratch")
    report = migrate_node_hash_layout(
        [scratch / "job_a.json", scratch / "job_b.json"],
        DeltaTableDatabase(scratch / "db"),
    )
    node = _node(report, job, label)
    assert node.new_table is not None
    table = DeltaTableDatabase(scratch / "db").get_committed_records(
        node.new_table, record_id_column=KEY
    )
    assert table is not None and node.node_hash is not None
    own = ContentHash.from_string(node.node_hash).to_prefixed_digest()
    table = table.filter(
        pc.equal(table[constants.NODE_HASH_COL], pa.scalar(own, pa.large_binary()))
    )
    row = table.slice(0, 1)
    index = row.schema.get_field_index("total")
    row = row.set_column(
        index, row.schema.field(index), pa.array([-1.0], row.schema.field(index).type)
    )
    database = DeltaTableDatabase(root / "db")
    database.add_records(node.new_table, row, record_id_column=KEY)
    database.flush()


def test_a_failed_check_stops_and_reports_every_node(tmp_path: Path) -> None:
    """The current table holds a row under a migrated key that is not the earlier
    row (a failed earlier attempt, or a wrong write): the node fails, the nodes
    before it are migrated and the later ones are not attempted, and a retry checks
    that row again rather than trusting it."""
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    _tamper(root, "job_a.json", "keep")
    jobs = [root / "job_a.json", root / "job_b.json"]

    for _ in range(2):
        with pytest.raises(NodeHashMigrationVerificationError) as raised:
            _ = migrate_node_hash_layout(jobs, DeltaTableDatabase(root / "db"))
        report = raised.value.report
        statuses = {
            (Path(n.job).name, n.label): n.status
            for n in report.nodes
            if n.status != "skipped"
        }
        assert statuses == {
            ("job_a.json", "fn"): "migrated",
            ("job_a.json", "fn2"): "migrated",
            ("job_a.json", "keep"): "failed",
            ("job_a.json", "sel"): "not attempted",
            ("job_b.json", "fn"): "not attempted",
            ("job_b.json", "fn2"): "not attempted",
            ("job_b.json", "keep"): "not attempted",
            ("job_b.json", "sel"): "not attempted",
        }
        failure = _node(report, "job_a.json", "keep").failure
        assert failure is not None and "'total' differs" in failure
        assert "keep: failed" in str(raised.value)
        assert "Migration stopped" in report.summary()


# ------------------------------------------------------ custom operators (P1)


@pytest.fixture
def registered(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        serialization.OPERATOR_REGISTRY, "KeepColumns", scenario.KeepColumns
    )


def test_rows_after_a_custom_operator_carry_a_null_node_hash(
    tmp_path: Path, registered: None
) -> None:
    """A custom operator's node hash is undefined, and so is every step's after it:
    their rows are carried with a null node hash and the key recipe for it, as a run
    of this version writes them."""
    migrated = _copy(scenario.CUSTOM_FIXTURE, tmp_path / "migrated")
    fresh = _copy(scenario.CUSTOM_FIXTURE, tmp_path / "fresh")

    report = migrate_node_hash_layout(
        migrated / "job.json", DeltaTableDatabase(migrated / "db")
    )

    for label in ("fn", "custom", "fn2"):
        node = _node(report, "job.json", label)
        assert (node.status, node.rows_migrated) == ("migrated", 3), label
    assert _node(report, "job.json", "fn").node_hash is not None
    assert _node(report, "job.json", "custom").node_hash is None
    assert _node(report, "job.json", "fn2").node_hash is None
    assert "null (undefined" in report.summary()
    job = PipelineJob.load(migrated / "job.json", DeltaTableDatabase(migrated / "db"))
    for label in ("fn", "custom", "fn2"):
        records = job.nodes[label].get_all_records()
        assert records is not None and records.num_rows == 3, label

    database = DeltaTableDatabase(fresh / "db")
    job = PipelineJob.load(fresh / "job.json", database)
    job.bind(sources={"a": scenario.source()})
    job.nodes["custom"].attach_databases(
        pipeline_database=database.at("custom"), cache_mode=CacheMode.LOG
    )
    _ = job.run()
    assert scenario.CALLS == []
    tables = _new_tables(DeltaTableDatabase(migrated / "db"))
    _same_tables(tables, _new_tables(DeltaTableDatabase(fresh / "db")))
    nulls = [
        table[constants.NODE_HASH_COL].null_count
        for path, table in tables.items()
        if path[1] != "combine"
    ]
    assert nulls == [3, 3]


def test_an_unregistered_custom_operator_is_refused_before_anything_is_written(
    tmp_path: Path,
) -> None:
    root = _copy(scenario.CUSTOM_FIXTURE, tmp_path / "store")
    files = _files(root)

    with pytest.raises(NodeHashMigrationError, match="'KeepColumns'") as raised:
        _ = migrate_node_hash_layout(root / "job.json", DeltaTableDatabase(root / "db"))

    assert "'custom'" in str(raised.value) and "register_operator" in str(raised.value)
    assert _files(root) == files


# -------------------------------------------------- tables found by name (P2)


def test_a_database_that_cannot_list_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    files = _files(root)

    def refuse(self: DeltaTableDatabase, prefix: tuple[str, ...] = ()) -> Any:
        raise TableListingNotSupportedError("no listing here")

    monkeypatch.setattr(DeltaTableDatabase, "list_table_paths", refuse)

    with pytest.raises(NodeHashMigrationError, match="cannot list its tables"):
        _ = migrate_node_hash_layout(
            root / "job_a.json", DeltaTableDatabase(root / "db")
        )

    assert _files(root) == files


def test_an_earlier_table_at_another_path_is_reported_never_read(
    tmp_path: Path,
) -> None:
    """The earlier ``fn`` table sits under the function's name at another hash (as
    another version would put it): it is not the node's, so the node is skipped
    and the table named; nothing is read from it."""
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    database = DeltaTableDatabase(root / "db")
    (path,) = [
        p
        for p in database.list_table_paths()
        if p[-1] == "pdb_v2" and p[1] == "combine"
    ]
    moved = (*path[:-2], "schema:" + "0" * 64, path[-1])
    _ = shutil.move(root / "db" / Path(*path[:-1]), root / "db" / Path(*moved[:-1]))

    report = migrate_node_hash_layout(
        [root / "job_a.json", root / "job_b.json"], DeltaTableDatabase(root / "db")
    )

    for job in ("job_a.json", "job_b.json"):
        node = _node(report, job, "fn")
        assert (node.status, node.skipped) == ("skipped", NODE_NO_OLD_TABLE)
        assert node.other_tables == (moved,)
        assert node.rows_migrated == 0
    assert "not this node's: " + "/".join(moved) in report.summary()
    assert not [
        p
        for p in DeltaTableDatabase(root / "db").list_table_paths()
        if p[-1] == "pdb_v3" and p[1] == "combine"
    ]


def test_content_scoped_tables_are_found_at_the_saved_runs_path(
    tmp_path: Path,
) -> None:
    """With ``table_scope="content_hash"`` a node's table path holds the saved run's
    content hash. A slot rebuilt on load with another identity (here a CSV file
    named like the run's in-memory source) gives the node another live content
    hash; the migration still reads and writes the tables at the saved run's path
    (review of PR 764, the item at ``node_hash_migration.py:497``)."""
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    path = root / "job_a.json"
    saved: dict[str, Any] = json.loads(path.read_text())
    for descriptor in saved["pipeline"]["nodes"].values():
        if descriptor.get("label") in ("fn", "sel"):
            descriptor["table_scope"] = "content_hash"
    units = root / "units.csv"
    units.write_text("subject,session,x,w,label\nm1,1,10,0.5,p\n")
    saved["bindings"]["sources"]["a"] = CSVSource(
        str(units),
        tag_columns=["subject", "session"],
        tag_only_columns=True,
        source_id="units",
        schema=pa.schema([*scenario.TAGS, *scenario.DATA]),
    ).to_config()
    path.write_text(json.dumps(saved))
    run_hashes = saved["run"]["node_job_content_hashes"]
    database = DeltaTableDatabase(root / "db")
    earlier = {
        "fn": next(p for p in database.list_table_paths() if p[1] == "combine"),
        "sel": next(
            p
            for p in database.list_table_paths()
            if p[-1] == "odb_v3" and p[2].startswith("973debf9")
        ),
    }
    for label, table in earlier.items():
        instance = "instance:" + ContentHash.from_string(run_hashes[label]).to_hex()
        folder = root / "db" / Path(*table[:-1])
        (folder / instance).mkdir()
        _ = shutil.move(folder / table[-1], folder / instance / table[-1])

    report = migrate_node_hash_layout([path], DeltaTableDatabase(root / "db"))

    reopened = DeltaTableDatabase(root / "db")
    for label, table in earlier.items():
        node = _node(report, "job_a.json", label)
        instance = "instance:" + ContentHash.from_string(run_hashes[label]).to_hex()
        assert (node.status, node.rows_migrated) == ("migrated", 3), label
        assert node.old_table == (*table[:-1], instance, table[-1])
        assert node.new_table is not None and node.new_table[-2] == instance
        written = reopened.get_committed_records(node.new_table, record_id_column=KEY)
        assert written is not None and written.num_rows == 3, label


# --------------------------------------------------- counts and claims (P2)


def test_a_job_given_twice_is_migrated_once(tmp_path: Path) -> None:
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    database = DeltaTableDatabase(root / "db")

    report = migrate_node_hash_layout(
        [root / "job_a.json", str(root / "job_a.json"), root / "." / "job_a.json"],
        database,
    )

    assert report.rows_migrated == 12
    assert len([n for n in report.nodes if n.label == "fn"]) == 1
    written = sum(
        t.num_rows for t in _new_tables(DeltaTableDatabase(root / "db")).values()
    )
    assert written == 12


def test_rows_a_run_wrote_are_not_reported_as_migration_claims(tmp_path: Path) -> None:
    """Job ``a`` ran with this version; its rows are a run's, not the migration's.
    Migrating ``b`` alone claims nothing; migrating both names ``a`` once."""
    root = _copy(scenario.FIXTURE, tmp_path / "store")
    _run_shared(root, "a")

    alone = migrate_node_hash_layout(
        root / "job_b.json", DeltaTableDatabase(root / "db"), dry_run=True
    )
    for label in LOGGED:
        node = _node(alone, "job_b.json", label)
        assert (node.claimed_from, node.rows_claimed) == ((), 0), label

    both = migrate_node_hash_layout(
        [root / "job_a.json", root / "job_b.json"], DeltaTableDatabase(root / "db")
    )
    for label in LOGGED:
        a = _node(both, "job_a.json", label)
        b = _node(both, "job_b.json", label)
        assert (a.rows_migrated, a.rows_already_present) == (0, 3), label
        assert (b.rows_migrated, b.rows_already_present) == (3, 0), label
        assert b.claimed_from == (f"{root / 'job_a.json'}: {label}",), label
