"""Job runs on a writable SpiralDB database: every table kind, the writer scope, save
and load (ITL-1844).

On the fake (``fake_spiral_sdk``); no live SpiralDB. Each job is run on a writable
SpiralDB database (``SpiralDBConnector(..., writable=True)``) and on Delta, and every
stored table is compared: same paths, same rows, apart from the columns a run fills
with its own time or a random id.
"""

from __future__ import annotations

import asyncio
import json
import warnings
import weakref
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

from typing_extensions import override

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators import SelectDataColumns
from orcapod.core.sources.cached_source import CachedSource
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBConnector,
)
from orcapod.contexts import get_default_context
from orcapod.databases import (
    spiral_database_identity,
    spiraldb_connector,
    spiraldb_writable_registry,
    spiraldb_write_scope,
)
from orcapod.databases.extension_aware_database import ExtensionAwareDatabase
from orcapod.databases.spiraldb_write_scope import database_writes
from orcapod.errors import RowFailuresWarning, SpiralDBScopeOpenError
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.pipeline import node_run
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import InvocationContext, SideEffectPod, sink_pod
from orcapod.sources import ArrowTableSource
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.types import CacheMode, ColumnConfig
from tests.test_databases import fake_spiral_sdk as fake

pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
    pytest.mark.filterwarnings(
        "ignore::orcapod.core.data_tags.DataTagMaterializationWarning"
    ),
]

JOB = "itl1844"
LAYOUTS = ("odb_v3", "pdb_v2", "rdb_v1", "sdb_v2", "tdb_v2")
# Filled by each run with its own time or a random id.
VOLATILE = {
    "__data_id",
    "__pipeline_record_id",
    "__pipeline_run_id",
    "__pod_ts",
    "__recorded_at",
    "_source_total",
    "_source_ratio",
    "executed_at",
    "pipeline_run_id",
}

calls: list[tuple[int, int]] = []
delivered: list[int] = []


@function_pod(output_keys=("total", "ratio"))
def combine(x: int, y: int) -> tuple[int, float]:
    calls.append((x, y))
    return x + y, x / y


def _deliver(total: int, ratio: float, ctx: Any) -> None:
    delivered.append(total)


def _rows(n: int = 3) -> pa.Table:
    """Two tags and two data columns."""
    schema = pa.schema(
        [
            pa.field("unit", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    return pa.table(
        {
            "unit": ["u1", "u2", "u1", "u2"][:n],
            "trial": [1, 1, 2, 2][:n],
            "x": [1, 2, 3, 4][:n],
            "y": [5, 6, 7, 8][:n],
        },
        schema=schema,
    )


def _cached(cache: Any, table: pa.Table, *, order: str = "as given") -> CachedSource:
    """The rows as a cached source, in one of the ``ORDERS`` arrangements: the
    columns as given or reversed, the tag argument in the other order, or the tags
    also data columns (data-tags)."""
    if order == "reversed":
        table = table.select(list(reversed(table.column_names)))
    return CachedSource(
        ArrowTableSource(
            table,
            tag_columns=["trial", "unit"]
            if order == "tags reversed"
            else ["unit", "trial"],
            tag_only_columns=order != "data-tags",
            source_id="trials",
            record_id_columns=["unit", "trial"],
        ),
        cache_database=cache,
    )


ORDERS = ["as given", "reversed", "tags reversed", "data-tags"]


def _job(
    database: Any,
    *,
    result_database: Any = None,
    table: pa.Table | None = None,
    cache_mode: CacheMode = CacheMode.LOG,
    order: str = "as given",
) -> PipelineJob:
    """Every table kind: a cached source (sdb), a function node (pdb, rdb), a logged
    operator node (odb) and a sink (tdb)."""
    job = PipelineJob(name=JOB, database=database, result_database=result_database)
    with job:
        source = _cached(database, _rows() if table is None else table, order=order)
        out = combine.pod(source, label="combine")
        SelectDataColumns(["total", "ratio"])(out, label="select")
        sink = sink_pod(_deliver)
        assert isinstance(sink, SideEffectPod)
        sink.process(out, label="sink")
    job.nodes["select"].attach_databases(
        pipeline_database=database.at(JOB), cache_mode=cache_mode
    )
    return job


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    calls.clear()
    delivered.clear()
    with fake.install(tmp_path):
        yield tmp_path
    calls.clear()
    delivered.clear()


def _database(dataset: str = "d") -> ConnectorArrowDatabase:
    return ConnectorArrowDatabase(SpiralDBConnector("p", dataset, writable=True))


def _database_tables(dataset: str = "d") -> list[str]:
    return sorted(
        t["name"]
        for t in fake.FakeClient()._store.tables()  # pyright: ignore[reportPrivateUsage]
        if t["dataset"] == dataset
    )


def _comparable(table: pa.Table) -> list[tuple[Any, ...]]:
    """The rows, apart from the volatile columns, as native values in no row order
    (sorted by their repr, so a null is never taken for the text ``"None"``)."""
    kept = [c for c in sorted(table.column_names) if c not in VOLATILE]
    return sorted(
        (tuple(row[c] for c in kept) for row in table.select(kept).to_pylist()),
        key=repr,
    )


def _types(table: pa.Table) -> dict[str, pa.DataType]:
    """The Arrow type of every column apart from the volatile ones."""
    return {f.name: f.type for f in table.schema if f.name not in VOLATILE}


def _same_tables(spiral_db: Any, delta: Any) -> None:
    """Same paths, and in each the same rows, apart from the volatile columns."""
    paths = sorted(spiral_db.list_table_paths())
    assert paths == sorted(delta.list_table_paths())
    for path in paths:
        on_spiral = spiral_db.get_all_records(path)
        on_delta = delta.get_all_records(path)
        assert on_spiral is not None and on_delta is not None, path
        assert on_spiral.schema.names == on_delta.schema.names, path
        assert _types(on_spiral) == _types(on_delta), path
        assert _comparable(on_spiral) == _comparable(on_delta), path


def _run(job: PipelineJob, entry: str, **kwargs: Any) -> Any:
    if entry == "sync":
        return job.run(**kwargs)
    if entry == "async orchestrator":
        return job.run(orchestrator=AsyncPipelineOrchestrator(), **kwargs)
    if entry == "run_async":
        return asyncio.run(job.run_async(**kwargs))
    assert entry == "node run"
    for label in ("select", "sink"):
        _ = job.nodes[label].run(**kwargs)
    return None


ENTRIES = ["sync", "async orchestrator", "run_async", "node run"]


# ------------------------------------------------------------ every table kind


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("order", ORDERS)
def test_every_table_kind_is_stored_as_on_delta(
    root: Path, entry: str, order: str
) -> None:
    spiral_db = _database()
    delta = DeltaTableDatabase(root / "delta")
    for database in (spiral_db, delta):
        _ = _run(_job(database, order=order), entry)
    assert sorted(p[-1] for p in spiral_db.list_table_paths()) == sorted(LAYOUTS)
    _same_tables(spiral_db, delta)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("dataset", ["other", "same"])
def test_a_separate_result_database_is_stored_as_on_delta(
    root: Path, entry: str, dataset: str
) -> None:
    """Results in a separate result database, on another dataset (two scopes) or on
    the same dataset through another connector (one scope), table by table as on
    Delta."""
    spiral_db, results = _database(), _database("r" if dataset == "other" else "d")
    delta = DeltaTableDatabase(root / "delta")
    delta_results = DeltaTableDatabase(root / "delta_results")
    _ = _run(_job(spiral_db, result_database=results), entry)
    _ = _run(_job(delta, result_database=delta_results), entry)
    if dataset == "other":
        _same_tables(spiral_db, delta)
        _same_tables(results, delta_results)
    else:
        on_delta = sorted(
            [*delta.list_table_paths(), *delta_results.list_table_paths()]
        )
        assert sorted(spiral_db.list_table_paths()) == on_delta
        on_results = set(delta_results.list_table_paths())
        for path in on_delta:
            on_spiral = spiral_db.get_all_records(path)
            expected = (delta_results if path in on_results else delta).get_all_records(
                path
            )
            assert on_spiral is not None and expected is not None, path
            assert on_spiral.schema.names == expected.schema.names, path
            assert _types(on_spiral) == _types(expected), path
            assert _comparable(on_spiral) == _comparable(expected), path


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_new_input_and_a_replay_are_stored_as_on_delta(
    root: Path, entry: str
) -> None:
    """A second run with one more row computes it alone; a REPLAY run of the operator
    reads the operator cache back, on both databases alike."""
    spiral_db = _database()
    delta = DeltaTableDatabase(root / "delta")
    for database in (spiral_db, delta):
        _ = _run(_job(database, table=_rows(3)), entry)
    calls.clear()
    for database in (spiral_db, delta):
        _ = _run(_job(database, table=_rows(4)), entry)
    assert calls == [(4, 8), (4, 8)]
    _same_tables(spiral_db, delta)
    replayed = []
    for database in (spiral_db, delta):
        job = _job(database, table=_rows(4), cache_mode=CacheMode.REPLAY)
        _ = _run(job, entry)
        replayed.append(_comparable(job.nodes["select"].as_table()))
    assert replayed[0] == replayed[1] and len(replayed[0]) == 4
    _same_tables(spiral_db, delta)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("order", ORDERS)
def test_replayed_completions_read_the_tracking_table_once(
    monkeypatch: pytest.MonkeyPatch, entry: str, order: str
) -> None:
    database = _database()
    job = _job(database, order=order)
    _ = _run(job, entry)
    delivered.clear()
    job.nodes["sink"].clear_cache()
    tracking_path = next(p for p in database.list_table_paths() if p[-1] == "tdb_v2")
    name = spiral_database_identity.spiral_table_name(tracking_path)
    table_id = fake.ExternalProject("p").table(f"d.{name}").table_id
    scan = fake.FakeKeyedTable.scan
    reads: list[Any] = []

    def counted(table_handle: fake.FakeKeyedTable, *args: Any, **kwargs: Any) -> Any:
        if table_handle.resource_id == table_id:
            reads.append(args[0] if args else kwargs.get("columns"))
        return scan(table_handle, *args, **kwargs)

    monkeypatch.setattr(fake.FakeKeyedTable, "scan", counted)
    _ = _run(job, entry)
    # One read of the log, of its key column alone (the scope's key index).
    assert reads == [["__record_id"]]
    assert delivered == []
    assert job.nodes["sink"].as_table().num_rows == 3


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_stale_checks_share_the_dataset_listing_during_each_run(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """Every listing of the dataset in a run: the one the run makes on first use
    (the run's catalog) serves every stale check (ITL-1899)."""
    listings: list[tuple[str, str]] = []
    list_tables = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]

    def counted(client: Any, project: str, dataset: str) -> dict[str, str]:
        listings.append((project, dataset))
        return list_tables(client, project, dataset)

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", counted)
    for order in ORDERS:
        listings.clear()
        database = _database()
        separate_connector = _database().at(JOB, "results")
        _ = _run(_job(database, result_database=separate_connector, order=order), entry)
        assert listings == [("p", "d")] * (2 if entry == "node run" else 1)


@pytest.mark.usefixtures("root")
def test_a_context_taking_node_stops_calling_after_a_failed_result_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed result write stops the run before another external call starts."""
    from orcapod.errors import OrcapodDatabaseWriteError

    invoked: list[int] = []

    @function_pod(output_keys="sent", ctx_arg="ctx")
    def send(x: int, ctx: InvocationContext) -> int:
        invoked.append(x)
        return x

    append = fake.FakeKeyedTable.append

    def refuse_second_result(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] == "rdb_v1" and len(invoked) >= 2:
            sent_column = next(
                column for column in batch.column_names if column.endswith("sent")
            )
            if invoked[1] in batch[sent_column].to_pylist():
                raise fake.SpiralError("second result was refused")
        return append(table, batch)

    database = _database()
    job = PipelineJob(name=JOB, database=database)
    with job:
        send.pod(_cached(database, _rows()), label="send")
    monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse_second_result)
    with pytest.raises(OrcapodDatabaseWriteError, match="second result was refused"):
        _ = job.nodes["send"].run()
    assert len(invoked) == 2


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
@pytest.mark.parametrize("target", ["combine", "select"])
def test_node_run_appends_function_results_as_one_batch(
    monkeypatch: pytest.MonkeyPatch, order: str, target: str
) -> None:
    database = _database()
    job = _job(database, order=order)
    append = fake.FakeKeyedTable.append
    appended: list[int] = []

    def counted(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] == "rdb_v1":
            appended.append(batch.num_rows)
        return append(table, batch)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", counted)
    fake.scan_log.clear()
    _ = job.nodes[target].run()
    result_path = next(p for p in database.list_table_paths() if p[-1] == "rdb_v1")
    result_name = spiral_database_identity.spiral_table_name(result_path)
    reads = [s for s in fake.scan_log if s.identifier == f"d.{result_name}"]
    assert (appended, len(reads)) == ([3], 0)
    assert job.nodes[target].as_table().num_rows == 3


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async", "node run"])
@pytest.mark.parametrize("order", ORDERS)
def test_a_failed_row_keeps_the_same_results_and_run_counts(
    root: Path, entry: str, order: str
) -> None:
    @function_pod(output_keys=("total", "ratio"))
    def partial_results(x: int, y: int) -> tuple[int, float]:
        if x == 2:
            raise ValueError("one row fails")
        return x + y, x / y

    spiral_db, delta, memory = (
        _database(),
        DeltaTableDatabase(root / "delta"),
        InMemoryArrowDatabase(),
    )
    for database in (spiral_db, delta, memory):
        job = PipelineJob(name=JOB, database=database)
        with job:
            cache = _cached(database, _rows(), order=order)
            result = partial_results.pod(cache, label="compute")
            SelectDataColumns(["total", "ratio"])(result, label="select")
        with pytest.warns(RowFailuresWarning):
            if entry == "node run":
                _ = job.nodes["select"].run()
                summary = job.nodes["select"].last_run
            else:
                summary = _run(job, entry)
        assert summary is not None
        counts = summary.nodes["compute"]
        assert (counts.computed, counts.reused, counts.failed) == (2, 0, 1)
        assert sorted(job.nodes["select"].as_table()["total"].to_pylist()) == [6, 10]
    _same_tables(spiral_db, delta)
    _same_tables(spiral_db, memory)


# ------------------------------------------------------------------ load only


@pytest.mark.usefixtures("root")
def test_a_loaded_job_reads_and_runs_load_only(root: Path) -> None:
    spiral_db = _database()
    job = _job(spiral_db)
    _ = job.run()
    saved = root / "job.json"
    job.save(saved)
    text = saved.read_text()
    assert '"writable": true' in text
    assert not any(word in text.lower() for word in ("secret", "token", "private"))
    loaded = PipelineJob.load(saved, database=_database())
    for label in ("combine", "select"):
        stored = loaded.nodes[label].as_source().as_table()
        assert stored.num_rows == 3, label
    # Loading a saved job does not rebuild its cached source over the connector.
    _ = loaded.run(load_only=True)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_load_only_run_writes_new_cached_source_rows(entry: str) -> None:
    """A load-only run can write new cached source rows while leaving node tables
    unchanged."""
    spiral_db = _database()
    _ = _job(spiral_db).run()
    before = {p: spiral_db.get_all_records(p) for p in spiral_db.list_table_paths()}
    job = _job(spiral_db, table=_rows(4))
    _ = _run(job, entry, load_only=True)
    for path, rows in before.items():
        now = spiral_db.get_all_records(path)
        assert now is not None and rows is not None
        expected = 4 if path[-1] == "sdb_v2" else rows.num_rows
        assert now.num_rows == expected, path


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    ("saved_writable", "given_writable"), [(True, False), (False, True)]
)
def test_load_refuses_a_spiraldb_connector_of_the_other_kind(
    root: Path, saved_writable: bool, given_writable: bool
) -> None:
    saved = root / "job.json"
    if saved_writable:
        _job(_database()).save(saved)
    else:
        delta = DeltaTableDatabase(root / "delta")
        _job(delta).save(saved)
        data = json.loads(saved.read_text())
        data["bindings"]["database"] = ConnectorArrowDatabase(
            SpiralDBConnector("p", "d")
        ).to_config()
        saved.write_text(json.dumps(data))
    given = ConnectorArrowDatabase(SpiralDBConnector("p", "d", writable=given_writable))
    with pytest.raises(ValueError, match="bindings.database.*writable"):
        _ = PipelineJob.load(saved, database=given)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("given_writable", [True, False, None])
def test_load_refuses_a_saved_spiraldb_connector_with_a_store_key(
    root: Path, given_writable: bool | None
) -> None:
    """``store`` is not an option of this version: ``writable`` is."""
    saved = root / "job.json"
    _job(_database()).save(saved)
    data = json.loads(saved.read_text())
    connector = data["bindings"]["database"]["connector"]
    del connector["writable"]
    connector["store"] = True
    saved.write_text(json.dumps(data))
    # None: no override given; the refusal still names the saved value, never only
    # the missing connector (delta review of 047dbe290).
    given = (
        None
        if given_writable is None
        else ConnectorArrowDatabase(
            SpiralDBConnector("p", "d", writable=given_writable)
        )
    )
    with pytest.raises(ValueError, match=r"'store' key.*writable=True"):
        _ = PipelineJob.load(saved, database=given)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("given_writable", [True, False, None])
@pytest.mark.parametrize("saved_value", ["true", 1, None])
@pytest.mark.parametrize("binding", ["database", "result_database"])
def test_load_refuses_a_saved_writable_value_that_is_not_a_boolean(
    root: Path, given_writable: bool | None, saved_value: object, binding: str
) -> None:
    """A saved ``writable`` of another type is not read as plain (review of
    de39bbc4c): the refusal says it must be true or false and names
    ``writable=True`` (delta review of 637fc8551)."""
    saved = root / "job.json"
    _job(_database(), result_database=_database("r")).save(saved)
    data = json.loads(saved.read_text())
    data["bindings"][binding]["connector"]["writable"] = saved_value
    saved.write_text(json.dumps(data))
    # None: no override given; the refusal still names the saved value, never only
    # the missing connector (delta review of 047dbe290).
    given = (
        None
        if given_writable is None
        else ConnectorArrowDatabase(
            SpiralDBConnector("p", "d", writable=given_writable)
        )
    )
    with pytest.raises(
        ValueError,
        match=r"'writable' is .*must be true or false.*writable=True makes a writable "
        r"SpiralDB database",
    ):
        _ = PipelineJob.load(saved, database=given, result_database=given)


@pytest.mark.usefixtures("root")
def test_a_spiraldb_connector_config_with_a_store_key_is_refused() -> None:
    config = SpiralDBConnector("p", "d", writable=True).to_config()
    del config["writable"]
    config["store"] = True
    with pytest.raises(ValueError, match=r"'store' key.*writable=True"):
        _ = SpiralDBConnector.from_config(config)


@pytest.mark.usefixtures("root")
def test_the_writable_flag_is_saved_without_credentials() -> None:
    assert SpiralDBConnector("p", "d", writable=True).to_config() == {
        "connector_type": "spiraldb",
        "project_id": "p",
        "dataset": "d",
        "overrides": None,
        "writable": True,
    }
    assert "writable" not in SpiralDBConnector("p", "d").to_config()
    rebuilt = SpiralDBConnector.from_config(
        SpiralDBConnector("p", "d", writable=True).to_config()
    )
    assert rebuilt._writable_tables() is not None  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(TypeError, match="writable must be True or False"):
        _ = SpiralDBConnector("p", "d", writable="yes")  # pyright: ignore[reportArgumentType]


# ------------------------------------------------------------------ the scope


def _count_source_checks(job: PipelineJob) -> list[None]:
    """Record each ``check_for_new_data`` of the source the job holds for its slot."""
    source = job.nodes["trials"].bound_source
    assert source is not None
    checks: list[None] = []
    check = source.check_for_new_data

    def counted() -> bool:
        checks.append(None)
        return check()

    source.check_for_new_data = counted  # pyright: ignore[reportAttributeAccessIssue]  # counted on the instance the job holds
    return checks


@pytest.mark.usefixtures("root")
def test_a_database_write_outside_a_run_uses_its_own_scope() -> None:
    spiral_db = _database()
    assert _cached(spiral_db, _rows()).as_table().num_rows == 3
    spiral_db.add_records(
        ("t", "rdb_v1"),
        pa.table(
            {
                "__record_id": pa.array([b"r0"], pa.large_binary()),
                "v": [1],
                "__data_context": ["std:v1:default"],
            }
        ),
        record_id_column="__record_id",
    )
    spiral_db.flush()
    assert spiral_db.get_all_records(("t", "rdb_v1")) is not None


# ------------------------------------------- spiral-sdk's keyed-table deprecation


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_job_run_on_a_database_raises_no_keyed_table_deprecation(entry: str) -> None:
    """Every keyed-table open and create of a run (database tables, the schema table
    and their associated metadata) goes through the connector's helpers, which ignore the
    SDK's keyed-table deprecation; a second run reopens every table."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        for _ in range(2):
            _ = _run(_job(_database(), result_database=_database("r")), entry)
    assert sorted(p[-1] for p in _database().list_table_paths()) != []


# ------------------------------------------------ review round 1 (CodeRabbit, #693)


@pytest.mark.usefixtures("root")
def test_a_retried_attachment_flush_runs_under_its_dataset_scope() -> None:
    """An attachment whose flush failed is retried by the next run, also after the node
    was attached elsewhere; that run scopes the old attachment's dataset too."""
    job = _job(_database())
    old = _database("a").at(JOB)
    job.nodes["select"].attach_databases(
        pipeline_database=old, cache_mode=CacheMode.LOG
    )
    flush = old.flush
    failures: list[None] = []

    def failing_once() -> None:
        if not failures:
            failures.append(None)
            raise RuntimeError("flush lost")
        flush()

    old.flush = failing_once  # pyright: ignore[reportAttributeAccessIssue]  # this attachment's flush fails once
    with pytest.raises(Exception, match="flush lost"):
        _ = job.run()
    assert _database_tables("a") == []
    job.nodes["select"].attach_databases(
        pipeline_database=_database("b").at(JOB), cache_mode=CacheMode.LOG
    )
    _ = job.run()
    # The retry wrote the old attachment's operator cache, under a scope of its dataset.
    assert [p[-1] for p in _database("a").list_table_paths()] == ["odb_v3"]


def _wrapped(database: Any) -> ExtensionAwareDatabase:
    """``database`` under the library's extension-aware view."""
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    return ExtensionAwareDatabase(database, converter)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    ("saved_writable", "given_writable"), [(True, False), (False, True)]
)
def test_load_refuses_a_wrapped_spiraldb_connector_of_the_other_kind(
    root: Path, saved_writable: bool, given_writable: bool
) -> None:
    """The mode check sees through an ``ExtensionAwareDatabase`` view."""
    saved = root / "job.json"
    if saved_writable:
        _job(_database()).save(saved)
    else:
        _job(DeltaTableDatabase(root / "delta")).save(saved)
        data = json.loads(saved.read_text())
        data["bindings"]["database"] = ConnectorArrowDatabase(
            SpiralDBConnector("p", "d")
        ).to_config()
        saved.write_text(json.dumps(data))
    given = _wrapped(
        ConnectorArrowDatabase(SpiralDBConnector("p", "d", writable=given_writable))
    )
    with pytest.raises(ValueError, match="bindings.database.*writable"):
        _ = PipelineJob.load(saved, database=given)


@pytest.mark.usefixtures("root")
def test_a_wrapped_database_of_the_same_kind_loads(root: Path) -> None:
    saved = root / "job.json"
    _ = _job(_database()).run()
    _job(_database()).save(saved)
    loaded = PipelineJob.load(saved, database=_wrapped(_database()))
    assert loaded.nodes["combine"].as_source().as_table().num_rows == 3


@pytest.mark.usefixtures("root")
def test_a_job_on_a_wrapped_database_holds_its_scope_and_stores_as_on_delta(
    root: Path,
) -> None:
    """Scope discovery sees a writable SpiralDB database under an ``ExtensionAwareDatabase`` view: the run
    takes the dataset's scope, writes every table kind, and shares its state across views."""
    spiral_db = _database()
    delta = DeltaTableDatabase(root / "delta")
    _ = _job(_wrapped(spiral_db)).run()
    _ = _job(delta).run()
    _same_tables(spiral_db, delta)
    with database_writes([spiral_db]):
        with pytest.raises(SpiralDBScopeOpenError):
            _ = _job(_wrapped(_database()), table=_rows(4)).run()


@pytest.mark.usefixtures("root")
def test_the_scope_key_keeps_the_service_address_of_construction() -> None:
    """Changing the caller's overrides after construction moves neither the client, the
    scope nor the saved configuration to another service."""
    overrides = {"server.url": "https://one.example"}
    connector = SpiralDBConnector("p", "d", writable=True, overrides=overrides)
    key = connector._write_scope_key()  # pyright: ignore[reportPrivateUsage]
    overrides["server.url"] = "https://two.example"
    assert connector._write_scope_key() == key  # pyright: ignore[reportPrivateUsage]
    assert key[0] == "https://one.example"
    saved = connector.to_config()
    assert saved["overrides"] == {"server.url": "https://one.example"}
    saved["overrides"]["server.url"] = "https://three.example"
    assert connector.to_config()["overrides"] == {"server.url": "https://one.example"}
    loaded = SpiralDBConnector.from_config(connector.to_config())
    assert loaded._write_scope_key() == key  # pyright: ignore[reportPrivateUsage]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "given", ["https://api.fake.invalid", "https://api.fake.invalid/"]
)
def test_connectors_reaching_one_service_share_one_scope(given: str) -> None:
    """A writable connector with no address and one given the default address (also with
    a final slash) reach one service and share scope state. A connector to another
    service has a different identity and cannot open a competing scope for the pair."""
    plain = SpiralDBConnector("p", "d", writable=True)
    addressed = SpiralDBConnector("p", "d", {"server.url": given}, writable=True)
    other = SpiralDBConnector(
        "p", "d", {"server.url": "https://other.invalid"}, writable=True
    )
    databases = [ConnectorArrowDatabase(c) for c in (plain, addressed, other)]
    key = plain._write_scope_key()  # pyright: ignore[reportPrivateUsage]
    assert addressed._write_scope_key() == key  # pyright: ignore[reportPrivateUsage]
    assert other._write_scope_key() != key  # pyright: ignore[reportPrivateUsage]
    with spiraldb_write_scope.database_writes(databases[:2]):
        with pytest.raises(SpiralDBScopeOpenError, match="p/d"):
            with database_writes(databases[2:]):
                pass
        for database in databases[:2]:
            database.spiral_acquire_write_lock()
        held = [c._writable_tables()._run_state for c in (plain, addressed)]  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]
        assert held[0] is not None and held[0] is held[1]
    assert all(c._writable_tables()._run_state is None for c in (plain, addressed))  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("native", ["missing", "no address"])
def test_a_client_without_its_resolved_address_is_refused(
    monkeypatch: pytest.MonkeyPatch, native: str
) -> None:
    """A client that does not expose the address it resolved is refused when a run
    takes the scope: no address is guessed, and no scope is taken."""
    from types import SimpleNamespace

    connector = SpiralDBConnector("p", "d", writable=True)
    client = connector._client  # pyright: ignore[reportPrivateUsage]
    stand_in = (
        SimpleNamespace()
        if native == "missing"
        else SimpleNamespace(_native=SimpleNamespace(access_token=lambda: "t"))
    )
    monkeypatch.setattr(connector, "_client", stand_in)
    with pytest.raises(RuntimeError, match="resolved"):
        with database_writes([ConnectorArrowDatabase(connector)]):
            pass
    monkeypatch.setattr(connector, "_client", client)


@pytest.mark.usefixtures("root")
def test_a_write_through_another_connector_during_a_run_is_refused() -> None:
    """While a run holds the dataset's scope, a writable connector of its own (not one the
    run holds) is still refused, and writes nothing."""
    seen: list[BaseException] = []

    @function_pod(output_keys="z")
    def write_elsewhere(x: int) -> int:
        other = ConnectorArrowDatabase(SpiralDBConnector("p", "d", writable=True))
        row = pa.table(
            {
                "__data_context": pa.array(["std:v1:default"], pa.large_string()),
                "v": pa.array([x], pa.int64()),
            }
        )
        other.add_record(("elsewhere",), b"r", row, flush=False)
        try:
            other.flush()
        except SpiralDBScopeOpenError as exc:
            seen.append(exc)
        return x

    spiral_db = _database()
    job = PipelineJob(name=JOB, database=spiral_db)
    with job:
        write_elsewhere.pod(_cached(spiral_db, _rows()).select_data_columns(["x"]))
    _ = job.run()
    assert len(seen) == 3
    assert _database().list_table_paths(("elsewhere",)) == []


def test_a_job_with_no_writable_connector_in_the_process_takes_no_scope_and_walks_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no writable SpiralDB connector in the process, a run builds no write scope and
    walks no graph for one: every entry (sync, async, node run, load-only) on a job with
    a cached source, a function node, a logged operator node and a sink."""
    monkeypatch.setattr(
        spiraldb_writable_registry, "_writable_connectors", weakref.WeakSet()
    )
    walks: list[None] = []
    real_walk = node_run.write_scope_databases

    def counting_walk(*args: Any, **kwargs: Any) -> list[Any]:
        walks.append(None)
        return real_walk(*args, **kwargs)

    def no_scope(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a write scope was built")

    monkeypatch.setattr(node_run, "write_scope_databases", counting_walk)
    monkeypatch.setattr(spiraldb_write_scope, "database_writes", no_scope)
    calls.clear()
    delivered.clear()
    job = _job(InMemoryArrowDatabase())
    assert job.run().ok
    job.run(orchestrator=AsyncPipelineOrchestrator())
    asyncio.run(job.run_async())
    job.nodes["select"].clear_cache()
    job.nodes["select"].run()
    job.run(load_only=True)
    assert walks == []
    assert calls != []


def test_a_writable_connector_in_the_process_makes_the_run_walk_for_scopes(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The early return is only for a process without a writable connector: with one, the
    run walks its graph (and takes the database's scope, as the other tests show)."""
    walks: list[None] = []
    real_walk = node_run.write_scope_databases

    def counting_walk(*args: Any, **kwargs: Any) -> list[Any]:
        walks.append(None)
        return real_walk(*args, **kwargs)

    monkeypatch.setattr(node_run, "write_scope_databases", counting_walk)
    spiral_db = _database()
    assert spiraldb_writable_registry.any_writable_connector()
    _ = _job(spiral_db).run()
    assert len(walks) == 1


def _select_chain(n: int, database: Any) -> PipelineJob:
    job = PipelineJob(name="chain", database=database)
    with job:
        stream: Any = ArrowTableSource(
            _rows(), tag_columns=["unit", "trial"], tag_only_columns=True, source_id="t"
        )
        for i in range(n):
            names = ["x", "y"] if i % 2 == 0 else ["y", "x"]
            stream = SelectDataColumns(names)(stream, label=f"s{i}")
    return job


@pytest.mark.parametrize("load_only", [False, True])
def test_the_scope_walk_visits_each_node_a_bounded_number_of_times(
    monkeypatch: pytest.MonkeyPatch, load_only: bool
) -> None:
    """The walk for a run's scopes is linear in the graph: its attribute reads per node
    stay the same from a 51-node chain to a 401-node one (it was quadratic)."""

    def reads_per_node(n: int) -> float:
        job = _select_chain(n, InMemoryArrowDatabase())
        job.run()
        nodes = list(job.nodes.values())
        counted: list[None] = []

        def counting_getattr(obj: Any, name: str, *default: Any) -> Any:
            counted.append(None)
            return getattr(obj, name, *default)

        with monkeypatch.context() as patch:
            patch.setattr(node_run, "getattr", counting_getattr, raising=False)
            node_run.write_scope_databases(nodes, load_only=load_only)
        return len(counted) / len(nodes)

    small, large = reads_per_node(50), reads_per_node(400)
    assert large <= small * 1.1 + 0.5


# ------------------------------------------------- review of 291798da3 (ITL-1844)


def test_a_job_on_a_shared_writable_connector_takes_the_scope_after_its_original_is_gone(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writable connector's ``share_client`` copy is a registered writable connector: with
    the original closed and collected (and no other writable connector in the process),
    a job on the copy still takes the scope and stores as on Delta."""
    import gc

    monkeypatch.setattr(
        spiraldb_writable_registry, "_writable_connectors", weakref.WeakSet()
    )
    original = SpiralDBConnector("p", "d", writable=True)
    shared = original.share_client()
    original.close()
    del original
    _ = gc.collect()
    assert spiraldb_writable_registry.any_writable_connector()
    spiral_db = ConnectorArrowDatabase(shared)
    delta = DeltaTableDatabase(root / "delta")
    assert _job(spiral_db).run().ok
    assert _job(delta).run().ok
    _same_tables(spiral_db, delta)


@pytest.mark.usefixtures("root")
def test_a_job_on_a_writable_connector_and_its_shared_copy_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connector and its ``share_client`` copy bound in one run: the run takes ONE
    scope of the dataset and attaches it to the database tables of both."""
    from orcapod.databases.spiraldb_tables import SpiralDBTables

    connector = SpiralDBConnector("p", "d", writable=True)
    spiral_db = ConnectorArrowDatabase(connector)
    shared = connector.share_client()
    results = ConnectorArrowDatabase(shared)
    held: list[tuple[object, object]] = []
    real_hold = SpiralDBTables.attach_run

    def recording_hold(self: Any, check: Any) -> None:
        held.append((self, check))
        real_hold(self, check)

    monkeypatch.setattr(SpiralDBTables, "attach_run", recording_hold)
    assert _job(spiral_db, result_database=results.at("results")).run().ok
    assert results.list_table_paths(("results",)) != []
    tables = [connector._writable_tables(), shared._writable_tables()]  # pyright: ignore[reportPrivateUsage]
    assert len(held) == 2 and held[0][1] is held[1][1]
    assert {id(t) for t, _ in held} == {id(t) for t in tables}
    # A new scope can open after the run.
    with database_writes([spiral_db]):
        pass


def test_a_decorator_result_database_on_a_database_is_scoped(root: Path) -> None:
    """A function pod's own result database (``@function_pod(result_database=...)``)
    on a writable SpiralDB database is written under the run's scope on a cache miss, and a pod cache
    database (``pod_cache_database``) too."""
    on_spiral = ConnectorArrowDatabase(SpiralDBConnector("p", "f", writable=True))
    pod_cache = ConnectorArrowDatabase(SpiralDBConnector("p", "g", writable=True))

    @function_pod(
        output_keys=("total",),
        result_database=on_spiral.at("decorator"),
        pod_cache_database=pod_cache.at("pod"),
    )
    def add(x: int, y: int) -> int:
        return x + y

    spiral_db = _database()
    job = PipelineJob(name=JOB, database=spiral_db)
    with job:
        add.pod(_cached(spiral_db, _rows()), label="add")
    assert job.run().ok
    assert on_spiral.list_table_paths(("decorator",)) != []
    assert pod_cache.list_table_paths(("pod",)) != []


@pytest.mark.usefixtures("root")
def test_a_write_through_a_shared_copy_outside_the_run_is_refused() -> None:
    """A ``share_client`` copy is another connector: while a run holds the scope
    through the original, a write through the copy (not part of the run) is refused
    and nothing is written."""
    connector = SpiralDBConnector("p", "d", writable=True)
    outside = ConnectorArrowDatabase(connector.share_client())
    row = pa.table(
        {
            "__data_context": pa.array(["std:v1:default"], pa.large_string()),
            "v": pa.array([1], pa.int64()),
        }
    )
    with database_writes([ConnectorArrowDatabase(connector)]):
        outside.add_record(("elsewhere",), b"r", row, flush=False)
        with pytest.raises(SpiralDBScopeOpenError):
            outside.flush()
    assert _database().list_table_paths(("elsewhere",)) == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
def test_a_bound_function_pod_stream_built_outside_the_job_is_scoped(
    entry: str, cache: str
) -> None:
    """A function pod stream built outside the job (it becomes a bound slot) whose
    pod caches on a writable SpiralDB database (``result_database``, or a ``CachedFunctionPod`` through
    ``pod_cache_database``) writes under the run's scope."""
    on_spiral = ConnectorArrowDatabase(SpiralDBConnector("p", "f", writable=True))

    def add(x: int, y: int) -> int:
        return x + y

    if cache == "result_database":
        pod = function_pod(
            output_keys=("total",), result_database=on_spiral.at("outside")
        )(add)
    else:
        pod = function_pod(
            output_keys=("total",), pod_cache_database=on_spiral.at("outside")
        )(add)

    outside = pod.pod(
        ArrowTableSource(
            _rows(),
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="trials",
            record_id_columns=["unit", "trial"],
        )
    )
    job = PipelineJob(name=JOB, database=_database())
    with job:
        SelectDataColumns(["total"])(outside, label="select")
    _ = _run(job, entry)
    assert on_spiral.list_table_paths(("outside",)) != []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_load_only_run_over_an_outside_function_pod_stream_is_refused_not_busy(
    entry: str,
) -> None:
    """A load-only run reads no function pod stream built outside the job, so it takes
    no scope of that pod's database: on a busy dataset it gives the refusal that says
    how to run the input, never ``SpiralDBScopeOpenError`` (review of de39bbc4c)."""
    on_spiral = ConnectorArrowDatabase(SpiralDBConnector("p", "f", writable=True))

    def add(x: int, y: int) -> int:
        return x + y

    pod = function_pod(output_keys=("total",), result_database=on_spiral.at("outside"))(
        add
    )
    outside = pod.pod(
        ArrowTableSource(
            _rows(),
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="trials",
            record_id_columns=["unit", "trial"],
        )
    )
    job = PipelineJob(name=JOB, database=_database())
    with job:
        SelectDataColumns(["total"])(outside, label="select")
    with database_writes([on_spiral]):
        with pytest.raises(ValueError, match="function pod"):
            _ = _run(job, entry, load_only=True)
    assert on_spiral.list_table_paths(("outside",)) == []


class _LiveReader(ArrowTableSource):
    """A source that reads another stream live when read (``live_source_inputs``, the
    extension point of a source over another stream)."""

    def __init__(self, live: StreamProtocol, table: pa.Table) -> None:
        super().__init__(
            table,
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="live_reader",
            record_id_columns=["unit", "trial"],
        )
        self._live: StreamProtocol = live

    @property
    @override
    def live_source_inputs(self) -> tuple[StreamProtocol, ...]:
        return (self._live,)

    @override
    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, object] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        _ = self._live.as_table()
        return super().as_table(columns=columns, all_info=all_info)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "entry", ["sync", "async orchestrator", "run_async", "node run"]
)
def test_a_load_only_run_reading_an_outside_pod_through_a_live_wrapper_is_refused(
    entry: str,
) -> None:
    """A load-only run whose cached source reads an outside function pod's stream live
    (through a source's ``live_source_inputs``) is refused, as for a direct input,
    before any scope is taken, any source checked or anything written (delta review of
    047dbe290: it reached an unscoped write of the pod's results)."""
    on_pod = ConnectorArrowDatabase(SpiralDBConnector("p", "f", writable=True))
    cache = ConnectorArrowDatabase(SpiralDBConnector("p", "c", writable=True))

    computed: list[int] = []

    def add(x: int, y: int) -> int:
        computed.append(x)
        return x + y

    pod = function_pod(output_keys=("total",), result_database=on_pod.at("outside"))(
        add
    )
    outside = pod.pod(
        ArrowTableSource(
            _rows(),
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="trials",
            record_id_columns=["unit", "trial"],
        )
    )
    source = CachedSource(_LiveReader(outside, _rows()), cache_database=cache)
    job = PipelineJob(name=JOB, database=_database())
    with job:
        SelectDataColumns(["x"])(source, label="select")
    with pytest.raises(ValueError, match="load-only run cannot check source"):
        if entry == "node run":
            _ = job.nodes["select"].run(load_only=True)
        else:
            _ = _run(job, entry, load_only=True)
    assert computed == []
    for dataset in ("d", "f", "c"):
        assert _database_tables(dataset) == [], dataset


@pytest.mark.usefixtures("root")
def test_a_run_refused_a_write_scope_keeps_the_last_runs_save_state(root: Path) -> None:
    """A scope conflict stops run preparation before changing its saved row counts."""
    job = _job(_database())
    _ = job.run()
    before, after = root / "before.json", root / "after.json"
    job.nodes["select"].attach_databases(
        pipeline_database=_database("x").at(JOB), cache_mode=CacheMode.LOG
    )
    job.save(before)
    kept = json.loads(before.read_text())["run"]
    assert kept["expected_rows"]
    delivered.clear()
    with database_writes([_database("x")]):
        with pytest.raises(SpiralDBScopeOpenError):
            _ = job.run()
    job.save(after)
    assert json.loads(after.read_text())["run"] == kept
    assert delivered == []


# ------------------------------------------------- review of e1581afe9 (ITL-1844)


@pytest.mark.usefixtures("root")
def test_an_interrupted_hold_is_let_go_of(monkeypatch: pytest.MonkeyPatch) -> None:
    """An interruption once a scope is attached to a database's tables (before the scope
    has recorded them) still lets go of it: the next run on the same databases is not
    refused."""
    from orcapod.databases.spiraldb_tables import SpiralDBTables

    real = SpiralDBTables.attach_run
    interrupted: list[None] = []

    def attach_then_interrupt(self: Any, check: Any) -> None:
        real(self, check)
        if not interrupted:
            interrupted.append(None)
            raise KeyboardInterrupt

    monkeypatch.setattr(SpiralDBTables, "attach_run", attach_then_interrupt)
    databases = [_database("d")]
    with pytest.raises(KeyboardInterrupt):
        with database_writes(databases):
            pass
    monkeypatch.undo()
    with database_writes(databases):
        pass


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("job_database", ["in-memory", "spiral"])
def test_an_ephemeral_result_database_on_a_database_is_scoped(
    job_database: str,
) -> None:
    """A job's ephemeral result database (``set_ephemeral_database``) on a writable SpiralDB database is
    written under the run's scope: the run succeeds, its results are stored there, and
    the scope is closed."""
    from orcapod.types import NodeConfig

    database = InMemoryArrowDatabase() if job_database == "in-memory" else _database()
    ephemeral = _database("e")
    job = PipelineJob(name=JOB, database=database)
    with job:
        combine.pod(_cached(InMemoryArrowDatabase(), _rows()), label="combine")
    job.set_ephemeral_database(ephemeral)
    job.nodes["combine"].node_config = NodeConfig(is_result_ephemeral=True)
    assert job.run().ok
    fresh = _database("e")
    paths = fresh.list_table_paths()
    assert len(paths) == 1
    stored = fresh.get_all_records(paths[0])
    assert stored is not None and stored.num_rows == len(_rows())
    with database_writes([fresh]):
        pass


def _held_table_over(upstream: Any) -> Any:
    """A stream holding its rows, naming ``upstream`` as what it was built from."""
    from orcapod.core.streams import ArrowTableStream

    return ArrowTableStream(
        _rows().select(["unit", "trial", "x"]),
        tag_columns=["unit", "trial"],
        upstreams=(upstream,),
    )


def _twice_over(stream: Any) -> Any:
    from orcapod.core.nodes.function_node import FunctionJobNode

    def twice(x: int) -> int:
        return 2 * x

    pod: Any = function_pod(output_keys=("w",))(twice).pod
    return FunctionJobNode(pod, stream, pipeline_database=InMemoryArrowDatabase())


@pytest.mark.usefixtures("root")
def test_a_held_table_does_not_scope_its_upstream_pods_database() -> None:
    """A run over a table that holds its rows reads no pod behind it (ITL-1121), so it
    takes no scope of that pod's database: it runs while another writer holds it, and the
    pod is not called."""
    on_spiral = ConnectorArrowDatabase(SpiralDBConnector("p", "f", writable=True))
    called: list[int] = []

    def add(x: int, y: int) -> int:
        called.append(x)
        return x + y

    pod = function_pod(output_keys=("total",), result_database=on_spiral.at("behind"))(
        add
    )
    behind = pod.pod(
        ArrowTableSource(
            _rows(),
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="trials",
            record_id_columns=["unit", "trial"],
        )
    )
    node = _twice_over(_held_table_over(behind))
    with database_writes([on_spiral]):
        _ = node.run()
    assert node.as_table().num_rows == 3
    assert called == []


@pytest.mark.usefixtures("root")
def test_a_cached_source_behind_a_held_table_is_still_scoped() -> None:
    """A run checks every source it finds, also behind a held table, and a check can
    write a cached source's cache: its database stays among the run's scoped databases."""
    connector = SpiralDBConnector("p", "g", writable=True)
    cache = ConnectorArrowDatabase(connector)
    node = _twice_over(_held_table_over(_cached(cache.at("c"), _rows())))
    databases = node_run.write_scope_databases([node], load_only=False)
    scoped = spiraldb_write_scope.writable_connectors(databases)
    assert any(c is connector for c in scoped)


# ----------------------------------------------- independent review of 48aa8c871


def _receipt_job(database: Any, table: pa.Table, observe: Any, *labels: str) -> Any:
    """A tracked sink per label over one source of two tags and two data columns."""
    source = ArrowTableSource(
        table,
        tag_columns=["group", "item"],
        tag_only_columns=True,
        source_id="input",
        record_id_columns=["group", "item"],
    )
    job = PipelineJob(name="receipt", database=database)
    with job:
        pod = sink_pod(observe)
        assert isinstance(pod, SideEffectPod)
        for label in labels:
            pod.process(source, label=label)
    return job


def _receipt_rows(items: list[int]) -> pa.Table:
    schema = pa.schema(
        [
            pa.field("group", pa.large_string(), nullable=False),
            pa.field("item", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    return pa.table(
        {
            "group": ["g"] * len(items),
            "item": items,
            "x": [11 * i for i in items],
            "y": [i + 1 for i in items],
        },
        schema=schema,
    )


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator"])
@pytest.mark.parametrize("items", [[1, 2], [2, 1]])
def test_a_receipt_committed_during_the_run_is_not_delivered_again(
    entry: str, items: list[int]
) -> None:
    """Review B2: a receipt the run's scoped database commits during the execution
    (here from the first delivery, for the row not delivered yet) is seen by the
    completion lookup, as main's per-row lookup sees it: that row is not delivered
    again."""
    observed: list[int] = []
    receipts: dict[int, pa.Table] = {}
    database = _database()
    tracking: list[tuple[str, ...]] = []
    armed: list[bool] = []

    def observe(x: int, y: int, ctx: Any) -> None:
        if not armed:
            return  # the seed runs
        observed.append(x)
        if len(observed) == 1:
            later = 11 * items[1]
            database.add_records(
                tracking[0],
                receipts[later],
                record_id_column="__record_id",
                skip_duplicates=True,
                flush=True,
            )

    # The receipt of each row, as a run of that row alone records it.
    for item in items:
        seed = _database(f"seed{item}")
        _ = _receipt_job(seed, _receipt_rows([item]), observe, "sink").run()
        path = next(p for p in seed.list_table_paths() if p[-1] == "tdb_v2")
        receipt = seed.get_all_records(path, record_id_column="__record_id")
        assert receipt is not None and receipt.num_rows == 1
        receipts[11 * item] = receipt
        tracking[:] = [path]

    armed.append(True)
    job = _receipt_job(database, _receipt_rows(items), observe, "sink")
    _ = _run(job, entry)
    assert observed == [11 * items[0]]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
@pytest.mark.parametrize("labels", [("first", "second"), ("second", "first")])
def test_two_sinks_sharing_a_tracking_table_deliver_each_row_once(
    root: Path, entry: str, labels: tuple[str, str]
) -> None:
    """Two tracked sinks of one pod over one source share one invocation log; every
    row is delivered once, as on Delta."""
    observed: dict[str, list[int]] = {}
    for name, database in (
        ("spiral", _database()),
        ("delta", DeltaTableDatabase(root / "delta")),
    ):
        found: list[int] = []

        def observe(x: int, y: int, ctx: Any, found: list[int] = found) -> None:
            found.append(x)

        job = _receipt_job(database, _receipt_rows([1, 2, 3]), observe, *labels)
        _ = _run(job, entry)
        observed[name] = sorted(found)
    assert observed["spiral"] == observed["delta"] == [11, 22, 33]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
def test_a_node_run_over_a_delta_result_store_commits_every_row(
    root: Path, order: str
) -> None:
    """Review B4: a function node whose pipeline database is SpiralDB and whose result
    database is Delta keeps main's per-row commits: a fresh Delta reader sees each
    result as soon as it is stored."""
    results_root = root / "delta-results"
    visible: list[int] = []

    @function_pod(output_keys=("total", "ratio"))
    def counted(x: int, y: int) -> tuple[int, float]:
        reader = DeltaTableDatabase(results_root)
        visible.append(
            sum(
                stored.num_rows
                for path in reader.list_table_paths()
                if (stored := reader.get_all_records(path)) is not None
            )
        )
        return x + y, x / y

    job = PipelineJob(
        name=JOB,
        database=_database(),
        result_database=DeltaTableDatabase(results_root),
    )
    with job:
        source = _cached(InMemoryArrowDatabase(), _rows(), order=order)
        counted.pod(source, label="compute")
    _ = job.nodes["compute"].run()
    assert visible == [0, 1, 2]


def _result_appends(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Record the row count of every append to a result table (``rdb_v1``)."""
    append = fake.FakeKeyedTable.append
    appended: list[int] = []

    def counted(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] == "rdb_v1":
            appended.append(batch.num_rows)
        return append(table, batch)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", counted)
    return appended


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
def test_a_node_run_over_an_ephemeral_spiral_result_store_appends_once(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Review S2: an in-memory job with a writable SpiralDB ephemeral result store
    batches its node run: the three results are one append, and the node shows the
    rows and counts an in-memory ephemeral store gives."""
    from orcapod.types import NodeConfig

    outcomes: list[Any] = []
    for ephemeral in (_database(), InMemoryArrowDatabase()):
        job = PipelineJob(name=JOB, database=InMemoryArrowDatabase())
        with job:
            source = _cached(InMemoryArrowDatabase(), _rows(), order=order)
            combine.pod(source, label="combine")
        job.set_ephemeral_database(ephemeral)
        job.nodes["combine"].node_config = NodeConfig(is_result_ephemeral=True)
        with monkeypatch.context() as patch:
            appended = _result_appends(patch)
            _ = job.nodes["combine"].run()
        if isinstance(ephemeral, ConnectorArrowDatabase):
            assert appended == [3]
        summary = job.nodes["combine"].last_run
        assert summary is not None
        node = summary.nodes["combine"]
        outcomes.append(
            (
                (node.computed, node.reused, node.failed),
                _comparable(job.nodes["combine"].as_table()),
            )
        )
    assert outcomes[0] == outcomes[1]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
@pytest.mark.parametrize("target", ["combine", "select"])
def test_a_permanent_result_failure_keeps_the_rows_before_it(
    monkeypatch: pytest.MonkeyPatch, order: str, target: str
) -> None:
    """Review S1: a node run whose batched result append fails permanently writes the
    batch's rows one at a time, in order, up to the failing row: the results and
    pipeline records before it stay, as a node committing every row keeps them, the
    run fails with the row's error, and the scope is closed."""
    from orcapod.errors import OrcapodDatabaseWriteError

    append = fake.FakeKeyedTable.append
    attempted: list[list[int]] = []

    def trace_results(table: fake.FakeKeyedTable, batch: pa.Table) -> list[int]:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is None or record.path[-1] != "rdb_v1":
            return []
        return [
            value
            for column in batch.columns
            for value in column.to_pylist()
            if value in (6, 8, 10)
        ]

    def record_per_row_append(
        table: fake.FakeKeyedTable, batch: pa.Table
    ) -> fake.FakeKeyedTable:
        totals = trace_results(table, batch)
        if totals:
            attempted.append(totals)
        return append(table, batch)

    def refuse_total_8(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        totals = trace_results(table, batch)
        if totals:
            attempted.append(totals)
            if 8 in totals:
                raise fake.SpiralError("permanent failure writing total=8")
        return append(table, batch)

    reference_job = _job(_database("per-row"), order=order)
    with monkeypatch.context() as patch:
        patch.setattr(node_run, "batches_node_commits", lambda _node: False)
        patch.setattr(fake.FakeKeyedTable, "append", record_per_row_append)
        _ = reference_job.nodes[target].run()
    reference = [total for (total,) in attempted]
    assert sorted(reference) == [6, 8, 10]
    attempted.clear()

    job = _job(_database(), order=order)
    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", refuse_total_8)
        with pytest.raises(OrcapodDatabaseWriteError, match="total=8"):
            _ = job.nodes[target].run()
    # One batch of three, then one row at a time up to the failing row.
    batch, *single = attempted
    assert batch == reference
    failure = reference.index(8)
    assert single == [[total] for total in reference[: failure + 1]]
    kept = sorted(reference[:failure])
    fresh = _database()
    stored = {
        path[-1]: table
        for path in fresh.list_table_paths()
        if (table := fresh.get_all_records(path, record_id_column="result_id"))
        is not None
    }
    results = stored.get("rdb_v1")
    totals = [] if results is None else cast("list[int]", results["total"].to_pylist())
    assert sorted(totals) == kept
    records = stored.get("pdb_v2")
    result_ids = (
        [] if results is None else cast("list[bytes]", results["result_id"].to_pylist())
    )
    referenced_ids = (
        [] if records is None else cast("list[bytes]", records["__data_id"].to_pylist())
    )
    assert sorted(referenced_ids) == sorted(result_ids)
    assert stored["sdb_v2"].num_rows == 3
    # A recovery run can open a new scope after the failure.
    with database_writes([fresh]):
        fresh.spiral_acquire_write_lock()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
def test_a_partly_accepted_result_batch_leaves_no_dangling_pipeline_record(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Delta review of 1c7e53036: the service accepts the last row of a batched
    result append and loses the reply; the row-by-row retry then fails permanently
    on the batch's first row. The accepted result stays, unreferenced: the run
    fails with the first row's error, no pipeline record is written, so none
    dangles, and the result is a cache entry keyed by its input hash."""
    from orcapod.errors import OrcapodDatabaseWriteError

    append = fake.FakeKeyedTable.append
    attempted: list[list[int]] = []
    first_of_batch: list[int] = []

    def partly_accept(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] == "rdb_v1":
            totals = [
                value
                for column in batch.columns
                for value in column.to_pylist()
                if value in (6, 8, 10)
            ]
            attempted.append(totals)
            if len(totals) > 1:
                first_of_batch.append(totals[0])
                _ = append(table, batch.slice(len(totals) - 1, 1))
                raise fake.SpiralError("the reply was lost after a partial append")
            if totals == first_of_batch:
                raise fake.SpiralError("permanent failure on the first row")
        return append(table, batch)

    job = _job(_database(), order=order)
    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", partly_accept)
        with pytest.raises(OrcapodDatabaseWriteError, match="first row"):
            _ = job.nodes["combine"].run()
    batch, *single = attempted
    assert sorted(batch) == [6, 8, 10]
    assert single == [batch[:1]]
    fresh = _database()
    stored = {
        path[-1]: table
        for path in fresh.list_table_paths()
        if (table := fresh.get_all_records(path)) is not None
    }
    results = stored.get("rdb_v1")
    assert results is not None
    assert results["total"].to_pylist() == [batch[-1]]
    records = stored.get("pdb_v2")
    assert records is None or records.num_rows == 0


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
def test_an_ambiguous_batch_reply_publishes_the_accepted_prefix(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Delta review of cb56f9f88: the service accepts the first and last rows of a
    batched result append and loses the reply; the row-by-row retry then finds the
    first row stored (no second append), publishes its pipeline record, and fails
    permanently on the middle row. Only the last row, accepted beyond the retried
    prefix, stays without a pipeline record; no record dangles, and a later run
    reuses it as a cached result, appending only the middle row."""
    from orcapod.errors import OrcapodDatabaseWriteError

    append = fake.FakeKeyedTable.append
    attempted: list[list[int]] = []
    batch_order: list[int] = []

    def totals_of(table: fake.FakeKeyedTable, batch: pa.Table) -> list[int] | None:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is None or record.path[-1] != "rdb_v1":
            return None
        return [
            value
            for column in batch.columns
            for value in column.to_pylist()
            if value in (6, 8, 10)
        ]

    def accept_the_edges(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        totals = totals_of(table, batch)
        if totals is not None:
            attempted.append(totals)
            if len(totals) > 1:
                batch_order.extend(totals)
                _ = append(table, batch.take(pa.array([0, len(totals) - 1])))
                raise fake.SpiralError("the reply was lost after a partial append")
            if totals == batch_order[1:2]:
                raise fake.SpiralError("permanent failure on the middle row")
        return append(table, batch)

    def stored() -> dict[str, pa.Table]:
        fresh = _database()
        return {
            path[-1]: table
            for path in fresh.list_table_paths()
            if (table := fresh.get_all_records(path, record_id_column="result_id"))
            is not None
        }

    def referenced_totals(tables: dict[str, pa.Table]) -> list[int]:
        """The totals of the stored results that a pipeline record points to; every
        pipeline record must point to a stored result."""
        by_id: dict[bytes, int] = dict(
            zip(
                cast("list[bytes]", tables["rdb_v1"]["result_id"].to_pylist()),
                cast("list[int]", tables["rdb_v1"]["total"].to_pylist()),
            )
        )
        records = tables.get("pdb_v2")
        ids = (
            []
            if records is None
            else cast("list[bytes]", records["__data_id"].to_pylist())
        )
        assert all(i in by_id for i in ids)
        return sorted(by_id[i] for i in ids)

    job = _job(_database(), order=order)
    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", accept_the_edges)
        with pytest.raises(OrcapodDatabaseWriteError, match="middle row"):
            _ = job.nodes["combine"].run()
    first, middle, last = batch_order
    # The batch, then only the middle row: the accepted first row is not appended again.
    assert attempted == [batch_order, [middle]]
    tables = stored()
    assert sorted(cast("list[int]", tables["rdb_v1"]["total"].to_pylist())) == sorted(
        [first, last]
    )
    assert referenced_totals(tables) == [first]

    recovery: list[list[int]] = []

    def record_appends(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        totals = totals_of(table, batch)
        if totals is not None:
            recovery.append(totals)
        return append(table, batch)

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", record_appends)
        _ = _job(_database(), order=order).nodes["combine"].run()
    assert recovery == [[middle]]
    tables = stored()
    assert sorted(cast("list[int]", tables["rdb_v1"]["total"].to_pylist())) == [
        6,
        8,
        10,
    ]
    assert referenced_totals(tables) == [6, 8, 10]
