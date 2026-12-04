"""Job runs on a writable SpiralDB database: every table kind, the writer lease, save
and load (ITL-1844).

On the fake (``fake_spiral_sdk``); no live SpiralDB. Each job is run on a writable
SpiralDB database (``SpiralDBKeyedConnector(..., writable=True)``) and on Delta, and every
stored table is compared: same paths, same rows, apart from the columns a run fills
with its own time or a random id.
"""

from __future__ import annotations

import asyncio
import json
import warnings
import weakref
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, Never, cast
from unittest.mock import patch

import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import PipelineJob, function_pod
from orcapod.contexts import get_default_context
from orcapod.core.function_pod import FallThroughPod, FunctionPod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode, SourceNode
from orcapod.core.operators import SelectDataColumns
from orcapod.core.sources.cached_source import CachedSource, SOURCE_RECORDED_AT_COL
from orcapod.core.streams.base import typed_zero_row_table
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDatabase,
    SpiralDBKeyedConnector,
    SQLiteConnector,
    spiraldb_lease,
)
from orcapod.databases.extension_aware_database import ExtensionAwareDatabase
from orcapod.databases.spiraldb_keyed import (
    connector as spiraldb_connector,
)
from orcapod.databases.spiraldb_keyed import identity as spiral_database_identity
from orcapod.databases.spiraldb_keyed import (
    writable_registry as spiraldb_writable_registry,
)
from orcapod.databases.spiraldb_keyed import (
    write_scope as spiraldb_write_scope,
)
from orcapod.databases.spiraldb_keyed.write_scope import database_writes, take_lease
from orcapod.databases.store_table_names import is_spiral_lease_table_name
from orcapod.errors import (
    RowFailuresWarning,
    SpiralDBLeaseRequiredError,
    UnboundSourceError,
    UnstorableColumnError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline import node_run
from orcapod.pipeline.execution_context import ExecutionContext
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import (
    InvocationContext,
    SideEffectJobNode,
    SideEffectPod,
    sink_pod,
)
from orcapod.sources import ArrowTableSource
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.types import CacheMode, ColumnConfig, ContentHash, NodeConfig
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_docs._doc_samples import extract_blocks, run_blocks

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
    tags = ["unit", "trial"]
    if order == "reversed":
        table = table.select(list(reversed(table.column_names)))
        tags.reverse()
    return CachedSource(
        ArrowTableSource(
            table,
            tag_columns=tags[::-1] if order == "tags reversed" else tags,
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
    return ConnectorArrowDatabase(SpiralDBKeyedConnector("p", dataset, writable=True))


def _database_tables(dataset: str = "d") -> list[str]:
    return sorted(
        t["name"]
        for t in fake.FakeClient()._store.tables()  # pyright: ignore[reportPrivateUsage]
        if t["dataset"] == dataset and not is_spiral_lease_table_name(t["name"])
    )


def _lease_tables(dataset: str = "d") -> list[str]:
    return sorted(
        t["name"]
        for t in fake.FakeClient()._store.tables()  # pyright: ignore[reportPrivateUsage]
        if t["dataset"] == dataset and is_spiral_lease_table_name(t["name"])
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


def _same_tables(left: Any, right: Any, *, same_column_order: bool = True) -> None:
    """Same paths, and in each the same rows, apart from the volatile columns."""
    paths = sorted(left.list_table_paths())
    assert paths == sorted(right.list_table_paths())
    for path in paths:
        left_table = left.get_all_records(path)
        right_table = right.get_all_records(path)
        assert left_table is not None and right_table is not None, path
        if same_column_order:
            assert left_table.schema.names == right_table.schema.names, path
        assert _types(left_table) == _types(right_table), path
        assert _comparable(left_table) == _comparable(right_table), path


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
# Leases one run of an entry takes: a node run runs two nodes, each with its own.
LEASES = {"sync": 1, "async orchestrator": 1, "run_async": 1, "node run": 2}


# ------------------------------------------------------------ every table kind


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("writable", [True, False])
def test_spiral_database_forwards_explicit_write_mode(writable: bool) -> None:
    overrides = {"server.url": "https://example.invalid"}
    default = SpiralDatabase("p", "d", overrides=overrides)
    default_backend = ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "d", overrides=overrides, writable=True)
    )
    assert default.to_config() == default_backend.to_config()

    overrides_first = SpiralDatabase("p", "d", overrides=overrides, writable=writable)
    writable_first = SpiralDatabase("p", "d", writable=writable, overrides=overrides)
    explicit = ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "d", overrides=overrides, writable=writable)
    )
    assert (
        overrides_first.to_config()
        == writable_first.to_config()
        == explicit.to_config()
    )


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
@pytest.mark.parametrize("order", ["as given", "reversed"])
def test_spiral_database_stores_every_role_like_the_explicit_backend(
    entry: str, order: str
) -> None:
    database = SpiralDatabase("p", "factory")
    explicit = _database("explicit")
    for backend in (database, explicit):
        calls.clear()
        delivered.clear()
        _ = _run(_job(backend, order=order), entry)
        assert sorted(calls) == [(1, 5), (2, 6), (3, 7)]
        assert sorted(delivered) == [6, 8, 10]

    assert sorted(path[-1] for path in database.list_table_paths()) == sorted(LAYOUTS)
    _same_tables(database, explicit)
    assert _database_tables("factory") == _database_tables("explicit")


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
def test_overdeep_pipeline_path_is_refused_before_writes(entry: str) -> None:
    database = _database().at("a", "b", "c", "d", "e")
    with pytest.raises(ValueError, match=r"combine.*depth \d+ exceeds maximum 10"):
        _run(_job(database, result_database=_database("results")), entry)
    assert _database_tables() == [] and _lease_tables() == []
    assert calls == []


def test_sqlite_job_checks_the_pipeline_path_at_compile_time() -> None:
    database = ConnectorArrowDatabase(SQLiteConnector()).at("a", "b", "c", "d", "e")
    with pytest.raises(ValueError, match=r"combine.*depth \d+ exceeds maximum 10"):
        with PipelineJob(
            name=JOB, database=database, result_database=InMemoryArrowDatabase()
        ):
            combine.pod(_other_source(), label="combine")


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
def test_spiral_database_storage_is_stable_across_arrangements(entry: str) -> None:
    original = SpiralDatabase("p", "original")
    reordered = SpiralDatabase("p", "reordered")
    _ = _run(_job(original, order="as given"), entry)
    _ = _run(_job(reordered, order="reversed"), entry)

    assert sorted(path[-1] for path in original.list_table_paths()) == sorted(LAYOUTS)
    assert _database_tables("original") == _database_tables("reordered")
    _same_tables(original, reordered, same_column_order=False)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
@pytest.mark.parametrize("storage", ["source cache", "pipeline tag", "operator cache"])
@pytest.mark.parametrize(
    ("name", "values"),
    [
        ("elapsed", pa.array([1, 2, 3], type=pa.duration("us"))),
        ("digest", pa.array([b"ab", b"cd", b"ef"], type=pa.binary(2))),
    ],
)
def test_unsupported_job_column_is_refused_before_writes(
    entry: str, storage: str, name: str, values: pa.Array[Any]
) -> None:
    database = _database()
    tags = ["unit", "trial"]
    if storage == "pipeline tag":
        tags.append(name)
    with pytest.raises(UnstorableColumnError, match=name):
        with PipelineJob(name=JOB, database=database) as job:
            combine.pod(_cached(database, _rows()), label="first")
            source = ArrowTableSource(
                _rows().append_column(name, values),
                tag_columns=tags,
                tag_only_columns=True,
                source_id="other_trials",
            )
            if storage == "source cache":
                combine.pod(
                    CachedSource(source, cache_database=database), label="second"
                )
            elif storage == "pipeline tag":
                combine.pod(source, label="second")
            else:
                SelectDataColumns(["x", name])(source, label="second")
        if storage == "operator cache":
            job.nodes["second"].attach_databases(
                pipeline_database=database.at(JOB), cache_mode=CacheMode.LOG
            )
        _run(job, entry)
    assert _database_tables() == [] and _lease_tables() == []
    assert calls == []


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
    # Each run took the database's lease once and released it.
    assert len(_lease_tables()) == LEASES[entry]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("dataset", ["other", "same"])
def test_a_separate_result_database_is_stored_as_on_delta(
    root: Path, entry: str, dataset: str
) -> None:
    """Results in a separate result database, on another dataset (two leases) or on
    the same dataset through another connector (one lease), table by table as on
    Delta."""
    spiral_db, results = _database(), _database("r" if dataset == "other" else "d")
    delta = DeltaTableDatabase(root / "delta")
    delta_results = DeltaTableDatabase(root / "delta_results")
    _ = _run(_job(spiral_db, result_database=results), entry)
    _ = _run(_job(delta, result_database=delta_results), entry)
    if dataset == "other":
        _same_tables(spiral_db, delta)
        _same_tables(results, delta_results)
        assert len(_lease_tables("d")) == LEASES[entry]
        assert len(_lease_tables("r")) == LEASES[entry]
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
        assert len(_lease_tables("d")) == LEASES[entry]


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
    # One read of the log, of its key column alone (the lease's key index).
    assert reads == [["__record_id"]]
    assert delivered == []
    assert job.nodes["sink"].as_table().num_rows == 3


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_stale_checks_share_the_dataset_listing_during_each_run(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    listings: list[tuple[str, str]] = []
    list_tables = spiraldb_connector._list_keyed_tables  # pyright: ignore[reportPrivateUsage]

    def counted(client: Any, project: str, dataset: str) -> dict[str, str]:
        listings.append((project, dataset))
        return list_tables(client, project, dataset)

    monkeypatch.setattr(spiraldb_connector, "_list_keyed_tables", counted)
    for order in ORDERS:
        listings.clear()
        database = _database()
        separate_connector = _database().at(JOB, "results")
        _ = _run(_job(database, result_database=separate_connector, order=order), entry)
        assert listings == [("p", "d")] * LEASES[entry]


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


def test_spiral_database_job_round_trip_records_the_concrete_backend(
    root: Path,
) -> None:
    overrides = {"server.url": "https://example.invalid"}
    database = SpiralDatabase(project_id="p", dataset="d", overrides=overrides)
    results = SpiralDatabase(overrides=overrides, dataset="r", project_id="p")
    job = _job(database, result_database=results)
    _ = job.run()
    saved = root / "job.json"
    job.save(saved)
    bindings = json.loads(saved.read_text())["bindings"]

    explicit = ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "d", overrides=overrides, writable=True)
    )
    explicit_results = ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "r", overrides=overrides, writable=True)
    )
    for slot, dataset, backend in (
        ("database", "d", explicit),
        ("result_database", "r", explicit_results),
    ):
        assert bindings[slot] == backend.to_config()
        assert bindings[slot]["type"] == "connector_arrow_database"
        assert bindings[slot]["connector"] == {
            "connector_type": "spiraldb_keyed",
            "project_id": "p",
            "dataset": dataset,
            "overrides": overrides,
            "writable": True,
        }
    (cache_slot,) = (
        name
        for name, config in bindings["sources"].items()
        if config["source_type"] == "cached"
    )
    assert bindings["sources"][cache_slot]["cache_database"] == explicit.to_config()

    loaded = PipelineJob.load(
        saved, database=explicit, result_database=explicit_results
    )
    _ = loaded.run(load_only=True)
    for label in ("combine", "select"):
        original = job.nodes[label].as_source().as_table()
        restored = loaded.nodes[label].as_source().as_table()
        assert restored.num_rows == 3
        assert _comparable(restored) == _comparable(original)
    saved_again = root / "loaded.json"
    loaded.save(saved_again)
    recorded = json.loads(saved_again.read_text())["bindings"]
    for slot in ("database", "result_database"):
        assert recorded[slot] == bindings[slot]
    assert recorded["sources"][cache_slot]["cache_database"] == explicit.to_config()


@pytest.mark.usefixtures("root")
def test_a_loaded_job_reads_and_load_only_runs_take_no_lease(root: Path) -> None:
    spiral_db = _database()
    job = _job(spiral_db)
    _ = job.run()
    saved = root / "job.json"
    job.save(saved)
    text = saved.read_text()
    connector = json.loads(text)["bindings"]["database"]["connector"]
    assert connector["connector_type"] == "spiraldb_keyed"
    assert '"writable": true' in text
    assert not any(word in text.lower() for word in ("secret", "token", "private"))
    leases = _lease_tables()
    loaded = PipelineJob.load(saved, database=_database())
    for label in ("combine", "select"):
        stored = loaded.nodes[label].as_source().as_table()
        assert stored.num_rows == 3, label
    # A load-only run of the loaded job writes nothing: it takes no lease. (Its cached
    # source, over a connector database, is not rebuilt from the file.)
    _ = loaded.run(load_only=True)
    assert _lease_tables() == leases


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_load_only_run_over_a_cached_source_holds_its_lease(entry: str) -> None:
    """A cached source writes its cache when checked or read, so a load-only run takes
    the lease of the cache's database; it writes no node's table."""
    spiral_db = _database()
    _ = _job(spiral_db).run()
    before = {p: spiral_db.get_all_records(p) for p in spiral_db.list_table_paths()}
    job = _job(spiral_db, table=_rows(4))
    _ = _run(job, entry, load_only=True)
    assert len(_lease_tables()) == 1 + LEASES[entry]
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
            SpiralDBKeyedConnector("p", "d")
        ).to_config()
        saved.write_text(json.dumps(data))
    given = ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "d", writable=given_writable)
    )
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
            SpiralDBKeyedConnector("p", "d", writable=given_writable)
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
            SpiralDBKeyedConnector("p", "d", writable=given_writable)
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
    config = SpiralDBKeyedConnector("p", "d", writable=True).to_config()
    del config["writable"]
    config["store"] = True
    with pytest.raises(ValueError, match=r"'store' key.*writable=True"):
        _ = SpiralDBKeyedConnector.from_config(config)


@pytest.mark.usefixtures("root")
def test_the_writable_flag_is_saved_without_credentials() -> None:
    assert SpiralDBKeyedConnector("p", "d", writable=True).to_config() == {
        "connector_type": "spiraldb_keyed",
        "project_id": "p",
        "dataset": "d",
        "overrides": None,
        "writable": True,
    }
    assert "writable" not in SpiralDBKeyedConnector("p", "d").to_config()
    rebuilt = SpiralDBKeyedConnector.from_config(
        SpiralDBKeyedConnector("p", "d", writable=True).to_config()
    )
    assert rebuilt._writable_tables() is not None  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(TypeError, match="writable must be True or False"):
        _ = SpiralDBKeyedConnector("p", "d", writable="yes")  # pyright: ignore[reportArgumentType]


# ------------------------------------------------------------------ the lease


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


def _held_by_another_writer(dataset: str = "d") -> Callable[[], None]:
    """Hold the dataset's lease as another writer would; returns its release."""
    _, release = take_lease(
        SpiralDBKeyedConnector("p", dataset, writable=True), "another writer"
    )
    return release


@pytest.mark.usefixtures("root")
def test_spiral_database_lease_example_runs_with_a_held_lease() -> None:
    page = (
        Path(__file__).resolve().parents[2] / "docs/concepts/spiraldb-keyed-database.md"
    )
    setup_and_lease = page.read_text().split("### A lease left behind", 1)[0]
    blocks = [replace(block, skip=False) for block in extract_blocks(setup_and_lease)]
    _, release = take_lease(
        SpiralDBKeyedConnector("my-project-123456", "pipeline_results", writable=True),
        "another writer",
    )
    try:
        with patch("builtins.print", wraps=print) as printed:
            results = run_blocks(blocks, str(page))
        assert all(result["status"] == "passed" for result in results), results
        printed.assert_called_once()
        assert isinstance(printed.call_args.args[0], spiraldb_lease.LeaseBusyError)
    finally:
        release()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("load_only", [False, True])
def test_a_second_writer_is_refused_before_anything(
    entry: str, load_only: bool
) -> None:
    release = _held_by_another_writer()
    job = _job(_database())
    checks = _count_source_checks(job)
    with pytest.raises(spiraldb_lease.LeaseBusyError, match="another writer"):
        _ = _run(job, entry, load_only=load_only)
    assert _database_tables() == []
    assert calls == [] and delivered == []
    # Refused before any source was checked (a cached source writes its cache then).
    assert checks == []
    # Once the other writer releases, the run goes ahead.
    release()
    if not load_only:
        _ = _run(job, entry)
        assert len(calls) == 3
        assert checks != []  # the counter sees the checks a run makes


@pytest.mark.usefixtures("root")
def test_a_second_writer_on_the_result_database_is_refused() -> None:
    release = _held_by_another_writer("r")
    job = _job(_database(), result_database=_database("r"))
    with pytest.raises(spiraldb_lease.LeaseBusyError):
        _ = job.run()
    assert _database_tables("d") == [] and _database_tables("r") == []
    # The lease the run took on its own database was released.
    _, own = take_lease(SpiralDBKeyedConnector("p", "d", writable=True), "check")
    own()
    release()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_the_lease_is_released_when_a_run_fails(entry: str) -> None:
    @function_pod(output_keys="z")
    def boom(x: int) -> int:
        raise RuntimeError("boom")

    spiral_db = _database()
    job = PipelineJob(name=JOB, database=spiral_db)
    with job:
        source = _cached(spiral_db, _rows())
        boom.pod(source.select_data_columns(["x"]), label="boom")
    orchestrator = (
        SyncPipelineOrchestrator(error_policy="fail_fast")
        if entry == "sync"
        else AsyncPipelineOrchestrator(error_policy="fail_fast")
    )
    with pytest.raises(Exception, match="boom"):
        if entry == "run_async":
            assert isinstance(orchestrator, AsyncPipelineOrchestrator)
            _ = asyncio.run(job.run_async(orchestrator=orchestrator))
        else:
            _ = job.run(orchestrator=orchestrator)
    # Released: another writer can take it.
    _held_by_another_writer()()


@pytest.mark.usefixtures("root")
def test_a_failed_release_after_a_run_raises_and_the_tables_are_complete(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spiral_db = _database()

    def failing(client: Any, lease: Any) -> None:
        raise spiraldb_lease.LeaseError("release lost")

    monkeypatch.setattr(spiraldb_lease, "release", failing)
    with pytest.raises(spiraldb_lease.LeaseError, match="release lost"):
        _ = _job(spiral_db).run()
    monkeypatch.undo()
    delta = DeltaTableDatabase(root / "delta")
    _ = _job(delta).run()
    fresh = _database()
    assert sorted(p[-1] for p in fresh.list_table_paths()) == sorted(LAYOUTS)
    _same_tables(fresh, delta)


@pytest.mark.usefixtures("root")
def test_a_release_whose_reopen_fails_after_a_run_raises_lease_error(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The service fails while the release reopens the lease table: the run raises
    ``LeaseError`` (not the SDK's error), and its tables are complete."""
    real_release = spiraldb_lease.release

    def release_with_reopen_lost(client: Any, lease: Any) -> None:
        def lost(*args: Any, **kwargs: Any) -> Any:
            raise TimeoutError("the service did not answer")

        with monkeypatch.context() as patch:
            patch.setattr(spiraldb_connector, "_open_keyed_table_by_id", lost)
            real_release(client, lease)

    monkeypatch.setattr(spiraldb_lease, "release", release_with_reopen_lost)
    with pytest.raises(spiraldb_lease.LeaseError) as raised:
        _ = _job(_database()).run()
    assert isinstance(raised.value.__cause__, TimeoutError)
    monkeypatch.undo()
    delta = DeltaTableDatabase(root / "delta")
    _ = _job(delta).run()
    _same_tables(_database(), delta)


@pytest.mark.usefixtures("root")
def test_a_failed_release_after_a_failed_run_is_noted_on_its_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @function_pod(output_keys="z")
    def boom(x: int) -> int:
        raise RuntimeError("boom")

    def failing(client: Any, lease: Any) -> None:
        raise spiraldb_lease.LeaseError("release lost")

    spiral_db = _database()
    job = PipelineJob(name=JOB, database=spiral_db)
    with job:
        boom.pod(_cached(spiral_db, _rows()).select_data_columns(["x"]), label="boom")
    monkeypatch.setattr(spiraldb_lease, "release", failing)
    with pytest.raises(RuntimeError, match="boom") as raised:
        _ = job.run(orchestrator=SyncPipelineOrchestrator(error_policy="fail_fast"))
    assert any("release lost" in note for note in raised.value.__notes__)


@pytest.mark.usefixtures("root")
def test_a_database_write_outside_a_run_is_refused_before_anything() -> None:
    spiral_db = _database()
    with pytest.raises(
        SpiralDBLeaseRequiredError,
        match=r"through the connectors of a job run \(job\.run\(\)",
    ):
        _ = _cached(spiral_db, _rows()).as_table()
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
    with pytest.raises(SpiralDBLeaseRequiredError):
        spiral_db.flush()
    assert _database_tables() == [] and _lease_tables() == []


# ------------------------------------------- spiral-sdk's keyed-table deprecation


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_job_run_on_a_database_raises_no_keyed_table_deprecation(entry: str) -> None:
    """Every keyed-table open and create of a run (database tables, the schema table and
    the lease generations) goes through the connector's helpers, which ignore the
    SDK's keyed-table deprecation; a second run reopens every table."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        for _ in range(2):
            _ = _run(_job(_database(), result_database=_database("r")), entry)
    assert sorted(p[-1] for p in _database().list_table_paths()) != []
    assert len(_lease_tables("d")) == 2 * LEASES[entry]


@pytest.mark.usefixtures("root")
def test_the_lease_raises_no_keyed_table_deprecation() -> None:
    """Acquire, check, release, a refused second writer and a clear by id: each open
    and create of a generation table is the connector's."""
    connector = SpiralDBKeyedConnector("p", "d", writable=True)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        check, release = take_lease(connector, "first")
        check()
        with pytest.raises(spiraldb_lease.LeaseBusyError) as refused:
            _ = take_lease(connector, "second")
        spiraldb_lease.clear(
            fake.FakeClient(),
            "p",
            "d",
            refused.value.table_id,
            confirm_writer_stopped=True,
        )
        _, again = take_lease(connector, "third")
        again()
        release()  # cleared already: writing the same marker is harmless
    # The SDK itself still warns on an open Orcapod did not make.
    with pytest.warns(DeprecationWarning, match="Keyed tables are deprecated"):
        _ = fake.FakeClient().keyed_table("p", "d", _lease_tables()[0])


# ------------------------------------------------ review round 1 (CodeRabbit, #693)


@pytest.mark.usefixtures("root")
def test_a_retried_attachment_flush_runs_under_its_dataset_lease() -> None:
    """An attachment whose flush failed is retried by the next run, also after the node
    was attached elsewhere; that run leases the old attachment's dataset too."""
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
    # The retry wrote the old attachment's operator cache, under a lease of its dataset.
    assert [p[-1] for p in _database("a").list_table_paths()] == ["odb_v3"]
    assert len(_lease_tables("a")) == 2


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
            SpiralDBKeyedConnector("p", "d")
        ).to_config()
        saved.write_text(json.dumps(data))
    given = _wrapped(
        ConnectorArrowDatabase(
            SpiralDBKeyedConnector("p", "d", writable=given_writable)
        )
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
def test_a_job_on_a_wrapped_database_holds_its_lease_and_stores_as_on_delta(
    root: Path,
) -> None:
    """Lease discovery sees a writable SpiralDB database under an ``ExtensionAwareDatabase`` view: the run
    takes the dataset's lease, writes every table kind, and a second writer waits on it."""
    spiral_db = _database()
    delta = DeltaTableDatabase(root / "delta")
    _ = _job(_wrapped(spiral_db)).run()
    _ = _job(delta).run()
    assert len(_lease_tables()) == 1
    _same_tables(spiral_db, delta)
    release = _held_by_another_writer()
    with pytest.raises(spiraldb_lease.LeaseBusyError):
        _ = _job(_wrapped(_database())).run()
    release()


@pytest.mark.usefixtures("root")
def test_the_lease_key_keeps_the_service_address_of_construction() -> None:
    """Changing the caller's overrides after construction moves neither the client, the
    lease nor the saved configuration to another service."""
    overrides = {"server.url": "https://one.example"}
    connector = SpiralDBKeyedConnector("p", "d", writable=True, overrides=overrides)
    key = connector._writer_lease_key()  # pyright: ignore[reportPrivateUsage]
    overrides["server.url"] = "https://two.example"
    assert connector._writer_lease_key() == key  # pyright: ignore[reportPrivateUsage]
    assert key[0] == "https://one.example"
    saved = connector.to_config()
    assert saved["overrides"] == {"server.url": "https://one.example"}
    saved["overrides"]["server.url"] = "https://three.example"
    assert connector.to_config()["overrides"] == {"server.url": "https://one.example"}
    loaded = SpiralDBKeyedConnector.from_config(connector.to_config())
    assert loaded._writer_lease_key() == key  # pyright: ignore[reportPrivateUsage]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "given", ["https://api.fake.invalid", "https://api.fake.invalid/"]
)
def test_connectors_reaching_one_service_share_one_lease(given: str) -> None:
    """A writable connector with no address and one given the default address (also with
    a final slash) reach one service: a run over both takes one lease, held by both
    databases; another service keeps its own lease."""
    plain = SpiralDBKeyedConnector("p", "d", writable=True)
    addressed = SpiralDBKeyedConnector("p", "d", {"server.url": given}, writable=True)
    other = SpiralDBKeyedConnector(
        "p", "d", {"server.url": "https://other.invalid"}, writable=True
    )
    databases = [ConnectorArrowDatabase(c) for c in (plain, addressed, other)]
    key = plain._writer_lease_key()  # pyright: ignore[reportPrivateUsage]
    assert addressed._writer_lease_key() == key  # pyright: ignore[reportPrivateUsage]
    assert other._writer_lease_key() != key  # pyright: ignore[reportPrivateUsage]
    with spiraldb_write_scope.database_writes(databases[:2], owner="test"):
        assert len(_lease_tables()) == 1
        held = [c._writable_tables()._lease_check for c in (plain, addressed)]  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]
        assert held[0] is not None and held[0] is held[1]
    assert all(c._writable_tables()._lease_check is None for c in (plain, addressed))  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]


@pytest.mark.usefixtures("root")
def test_first_write_checks_a_shared_lease_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Count the state reads after acquisition across connectors and successive runs."""
    reads: list[str] = []
    scan = fake.FakeKeyedTable.scan

    def counted(table: fake.FakeKeyedTable, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("limit") == 3:
            reads.append(table.resource_id)
        return scan(table, *args, **kwargs)

    monkeypatch.setattr(fake.FakeKeyedTable, "scan", counted)
    first, second = _database(), _database()
    for count, ids in enumerate((["a", "b"], ["d", "c"])):
        with database_writes([first, second], owner="test"):
            reads.clear()
            for database in (first, second, first):
                path = (f"table_{count}_{len(_database_tables())}", "rdb_v1")
                database.add_records(
                    path,
                    pa.table(
                        {
                            "__record_id": pa.array(
                                [item.encode() for item in ids], pa.large_binary()
                            ),
                            "value": [1, 2],
                            "__data_context": [get_default_context().context_key] * 2,
                        }
                    ),
                    record_id_column="__record_id",
                    flush=True,
                )
            assert len(reads) == 1

    checks: list[str] = []
    check = spiraldb_lease.check

    def counted_check(client: Any, lease: spiraldb_lease.Lease) -> None:
        checks.append(lease.table_id)
        check(client, lease)

    monkeypatch.setattr(spiraldb_lease, "check", counted_check)
    with database_writes([first, second], owner="no writes"):
        pass
    assert len(checks) == 1  # acquisition only


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("native", ["missing", "no address"])
def test_a_client_without_its_resolved_address_is_refused(
    monkeypatch: pytest.MonkeyPatch, native: str
) -> None:
    """A client that does not expose the address it resolved is refused when a run
    takes the lease: no address is guessed, and no lease is taken."""
    from types import SimpleNamespace

    connector = SpiralDBKeyedConnector("p", "d", writable=True)
    client = connector._client  # pyright: ignore[reportPrivateUsage]
    stand_in = (
        SimpleNamespace()
        if native == "missing"
        else SimpleNamespace(_native=SimpleNamespace(access_token=lambda: "t"))
    )
    monkeypatch.setattr(connector, "_client", stand_in)
    with pytest.raises(RuntimeError, match="resolved"):
        with database_writes([ConnectorArrowDatabase(connector)], owner="test"):
            pass
    assert _lease_tables() == []
    monkeypatch.setattr(connector, "_client", client)


@pytest.mark.usefixtures("root")
def test_a_write_through_another_connector_during_a_run_is_refused() -> None:
    """While a run holds the dataset's lease, a writable connector of its own (not one the
    run holds) is still refused, and writes nothing."""
    seen: list[BaseException] = []

    @function_pod(output_keys="z")
    def write_elsewhere(x: int) -> int:
        other = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "d", writable=True))
        row = pa.table(
            {
                "__data_context": pa.array(["std:v1:default"], pa.large_string()),
                "v": pa.array([x], pa.int64()),
            }
        )
        other.add_record(("elsewhere",), b"r", row, flush=False)
        try:
            other.flush()
        except SpiralDBLeaseRequiredError as exc:
            seen.append(exc)
        return x

    spiral_db = _database()
    job = PipelineJob(name=JOB, database=spiral_db)
    with job:
        write_elsewhere.pod(_cached(spiral_db, _rows()).select_data_columns(["x"]))
    _ = job.run()
    assert len(seen) == 3
    assert _database().list_table_paths(("elsewhere",)) == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("body_fails", [False, True])
def test_an_interrupted_release_still_releases_every_other_lease(
    monkeypatch: pytest.MonkeyPatch, body_fails: bool
) -> None:
    """A release interrupted (KeyboardInterrupt) does not skip the other leases, and the
    interruption raises once every release was attempted: after a failed body too,
    chained from the body's error (never only a note on it)."""
    real = spiraldb_lease.release
    interrupted: list[None] = []

    def interrupt_first(client: Any, lease: Any) -> None:
        if not interrupted:
            interrupted.append(None)
            raise KeyboardInterrupt
        real(client, lease)

    monkeypatch.setattr(spiraldb_lease, "release", interrupt_first)
    databases = [_database("d"), _database("r")]
    if body_fails:
        with pytest.raises(KeyboardInterrupt) as raised:
            with database_writes(databases, owner="test"):
                raise RuntimeError("body")
        cause = raised.value.__cause__
        assert isinstance(cause, RuntimeError) and str(cause) == "body"
    else:
        with pytest.raises(KeyboardInterrupt):
            with database_writes(databases, owner="test"):
                pass
    monkeypatch.undo()
    # The lease released after the interruption (the first one taken, released last
    # in reverse order) can be taken again.
    _, again = take_lease(SpiralDBKeyedConnector("p", "d", writable=True), "after")
    again()


def test_a_job_with_no_writable_connector_in_the_process_takes_no_lease_and_walks_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no writable SpiralDB connector in the process, a run builds no lease scope and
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

    def no_lease(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a lease scope was built")

    monkeypatch.setattr(node_run, "write_scope_databases", counting_walk)
    monkeypatch.setattr(spiraldb_write_scope, "database_writes", no_lease)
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


def test_a_writable_connector_in_the_process_makes_the_run_walk_for_leases(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The early return is only for a process without a writable connector: with one, the
    run walks its graph (and takes the database's lease, as the other tests show)."""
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
    assert len(_lease_tables()) == 1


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
def test_the_lease_walk_visits_each_node_a_bounded_number_of_times(
    monkeypatch: pytest.MonkeyPatch, load_only: bool
) -> None:
    """The walk for a run's leases is linear in the graph: its attribute reads per node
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


def test_a_job_on_a_shared_writable_connector_takes_the_lease_after_its_original_is_gone(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writable connector's ``share_client`` copy is a registered writable connector: with
    the original closed and collected (and no other writable connector in the process),
    a job on the copy still takes the lease and stores as on Delta."""
    import gc

    monkeypatch.setattr(
        spiraldb_writable_registry, "_writable_connectors", weakref.WeakSet()
    )
    original = SpiralDBKeyedConnector("p", "d", writable=True)
    shared = original.share_client()
    original.close()
    del original
    _ = gc.collect()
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
    lease of the dataset and attaches it to the database tables of both."""
    from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables

    connector = SpiralDBKeyedConnector("p", "d", writable=True)
    spiral_db = ConnectorArrowDatabase(connector)
    shared = connector.share_client()
    results = ConnectorArrowDatabase(shared)
    held: list[tuple[object, object]] = []
    real_hold = SpiralDBTables.hold_lease

    def recording_hold(self: Any, check: Any) -> None:
        held.append((self, check))
        real_hold(self, check)

    monkeypatch.setattr(SpiralDBTables, "hold_lease", recording_hold)
    assert _job(spiral_db, result_database=results.at("results")).run().ok
    assert results.list_table_paths(("results",)) != []
    assert len(_lease_tables()) == 1
    tables = [connector._writable_tables(), shared._writable_tables()]  # pyright: ignore[reportPrivateUsage]
    assert len(held) == 2 and held[0][1] is held[1][1]
    assert {id(t) for t, _ in held} == {id(t) for t in tables}
    # Released at the end: another writer can take the lease.
    _, again = take_lease(SpiralDBKeyedConnector("p", "d", writable=True), "after")
    again()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("body_fails", [False, True])
def test_an_interrupted_let_go_still_releases_every_lease(
    monkeypatch: pytest.MonkeyPatch, body_fails: bool
) -> None:
    """An interruption while a lease is let go of locally does not skip its remote
    release nor the other leases': every lease can be taken again, and the
    interruption raises (chained from a failed body's error)."""
    from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables

    real = SpiralDBTables.let_go_of_lease
    interrupted: list[None] = []

    def interrupt_first(self: Any, check: Any) -> None:
        if not interrupted:
            interrupted.append(None)
            raise KeyboardInterrupt
        real(self, check)

    monkeypatch.setattr(SpiralDBTables, "let_go_of_lease", interrupt_first)
    databases = [_database("d"), _database("r")]
    with pytest.raises(KeyboardInterrupt) as raised:
        with database_writes(databases, owner="test"):
            if body_fails:
                raise RuntimeError("body")
    if body_fails:
        cause = raised.value.__cause__
        assert isinstance(cause, RuntimeError) and str(cause) == "body"
    monkeypatch.undo()
    for dataset in ("d", "r"):
        _, again = take_lease(
            SpiralDBKeyedConnector("p", dataset, writable=True), "after"
        )
        again()
    # The same databases run again: no lease was left attached to their tables.
    with database_writes(databases, owner="next run"):
        pass


@pytest.mark.usefixtures("root")
def test_a_release_interruption_outranks_an_earlier_release_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a successful body, a release that fails with an error and a later one
    interrupted raise the interruption, with the error as a note on it."""
    real = spiraldb_lease.release
    seen: list[None] = []

    def fail_then_interrupt(client: Any, lease: Any) -> None:
        seen.append(None)
        real(client, lease)
        if len(seen) == 1:
            raise spiraldb_lease.LeaseError("first release failed")
        raise KeyboardInterrupt

    monkeypatch.setattr(spiraldb_lease, "release", fail_then_interrupt)
    with pytest.raises(KeyboardInterrupt) as raised:
        with database_writes([_database("d"), _database("r")], owner="test"):
            pass
    assert len(seen) == 2
    assert any("first release failed" in note for note in raised.value.__notes__)


def test_a_decorator_result_database_on_a_database_is_leased(root: Path) -> None:
    """A function pod's own result database (``@function_pod(result_database=...)``)
    on a writable SpiralDB database is written under the run's lease on a cache miss, and a pod cache
    database (``pod_cache_database``) too."""
    on_spiral = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "f", writable=True))
    pod_cache = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "g", writable=True))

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
    """A ``share_client`` copy is another connector: while a run holds the lease
    through the original, a write through the copy (not part of the run) is refused
    and nothing is written."""
    connector = SpiralDBKeyedConnector("p", "d", writable=True)
    outside = ConnectorArrowDatabase(connector.share_client())
    row = pa.table(
        {
            "__data_context": pa.array(["std:v1:default"], pa.large_string()),
            "v": pa.array([1], pa.int64()),
        }
    )
    with database_writes([ConnectorArrowDatabase(connector)], owner="run"):
        outside.add_record(("elsewhere",), b"r", row, flush=False)
        with pytest.raises(SpiralDBLeaseRequiredError):
            outside.flush()
    assert _database().list_table_paths(("elsewhere",)) == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
def test_a_bound_function_pod_stream_built_outside_the_job_is_leased(
    entry: str, cache: str
) -> None:
    """A function pod stream built outside the job (it becomes a bound slot) whose
    pod caches on a writable SpiralDB database (``result_database``, or a ``CachedFunctionPod`` through
    ``pod_cache_database``) writes under the run's lease."""
    on_spiral = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "f", writable=True))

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
    no lease of that pod's database: on a busy dataset it gives the refusal that says
    how to run the input, never ``LeaseBusyError`` (review of de39bbc4c)."""
    on_spiral = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "f", writable=True))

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
    release = _held_by_another_writer("f")
    try:
        with pytest.raises(ValueError, match="function pod") as refused:
            _ = _run(job, entry, load_only=True)
        assert not isinstance(refused.value, spiraldb_lease.LeaseBusyError)
    finally:
        release()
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
    before any lease is taken, any source checked or anything written (delta review of
    047dbe290: it reached an unleased write of the pod's results)."""
    on_pod = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "f", writable=True))
    cache = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "c", writable=True))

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
        assert _lease_tables(dataset) == [], dataset


@pytest.mark.usefixtures("root")
def test_a_run_refused_its_lease_keeps_the_last_runs_save_state(root: Path) -> None:
    """A run refused with ``LeaseBusyError`` changes nothing: a save afterwards records
    the last completed run's row counts as a save before it did (review of
    de39bbc4c)."""
    job = _job(_database())
    _ = job.run()
    before, after = root / "before.json", root / "after.json"
    job.save(before)
    expected = json.loads(before.read_text())["run"]["expected_rows"]
    assert expected
    release = _held_by_another_writer()
    try:
        with pytest.raises(spiraldb_lease.LeaseBusyError):
            _ = job.run()
    finally:
        release()
    job.save(after)
    assert json.loads(after.read_text())["run"].get("expected_rows") == expected


# ------------------------------------------------- review of e1581afe9 (ITL-1844)


@pytest.mark.usefixtures("root")
def test_an_interrupted_hold_is_let_go_of(monkeypatch: pytest.MonkeyPatch) -> None:
    """An interruption once a lease is attached to a database's tables (before the scope
    has recorded them) still lets go of it: the next run on the same databases is not
    refused."""
    from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables

    real = SpiralDBTables.hold_lease
    interrupted: list[None] = []

    def attach_then_interrupt(self: Any, check: Any) -> None:
        real(self, check)
        if not interrupted:
            interrupted.append(None)
            raise KeyboardInterrupt

    monkeypatch.setattr(SpiralDBTables, "hold_lease", attach_then_interrupt)
    databases = [_database("d")]
    with pytest.raises(KeyboardInterrupt):
        with database_writes(databases, owner="interrupted"):
            pass
    monkeypatch.undo()
    with database_writes(databases, owner="next run"):
        pass


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("datasets", [("d",), ("d", "r")])
def test_an_interruption_once_the_lease_is_taken_still_releases_it(
    monkeypatch: pytest.MonkeyPatch, datasets: tuple[str, ...]
) -> None:
    """An interruption right after the lease is acquired (before the scope goes on)
    still releases it: the claim was recorded inside the acquisition. Every dataset is
    free afterwards."""
    real = spiraldb_write_scope.take_lease
    taken: list[None] = []

    def take_then_interrupt(*args: Any, **kwargs: Any) -> Any:
        result = real(*args, **kwargs)
        taken.append(None)
        if len(taken) == len(datasets):
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(spiraldb_write_scope, "take_lease", take_then_interrupt)
    databases = [_database(dataset) for dataset in datasets]
    with pytest.raises(KeyboardInterrupt):
        with database_writes(databases, owner="interrupted"):
            pass
    monkeypatch.undo()
    for dataset in datasets:
        _, release = take_lease(
            SpiralDBKeyedConnector("p", dataset, writable=True), "after"
        )
        release()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("body", [asyncio.CancelledError, KeyboardInterrupt])
def test_a_release_interruption_after_an_interrupted_body_is_raised(
    monkeypatch: pytest.MonkeyPatch, body: type[BaseException]
) -> None:
    """A body cancelled or interrupted, then a release interrupted: the release's
    interruption is raised, chained from the body's, with an ordinary release error as
    a note; every lease is released."""
    real = spiraldb_lease.release
    seen: list[None] = []
    released = KeyboardInterrupt("release interrupted")

    def fail_then_interrupt(client: Any, lease: Any) -> None:
        seen.append(None)
        real(client, lease)
        if len(seen) == 1:
            raise spiraldb_lease.LeaseError("first release failed")
        raise released

    monkeypatch.setattr(spiraldb_lease, "release", fail_then_interrupt)
    stopped = body("body stopped")
    with pytest.raises(KeyboardInterrupt) as raised:
        with database_writes([_database("d"), _database("r")], owner="test"):
            raise stopped
    assert raised.value is released
    assert raised.value.__cause__ is stopped
    assert any("first release failed" in note for note in raised.value.__notes__)
    monkeypatch.undo()
    for dataset in ("d", "r"):
        _, release = take_lease(
            SpiralDBKeyedConnector("p", dataset, writable=True), "after"
        )
        release()


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("job_database", ["in-memory", "spiral"])
def test_an_ephemeral_result_database_on_a_database_is_leased(
    job_database: str,
) -> None:
    """A job's ephemeral result database (``set_ephemeral_database``) on a writable SpiralDB database is
    written under the run's lease: the run succeeds, its results are stored there, and
    the lease is released."""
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
    _, release = take_lease(SpiralDBKeyedConnector("p", "e", writable=True), "after")
    release()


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
def test_a_held_table_does_not_lease_its_upstream_pods_database() -> None:
    """A run over a table that holds its rows reads no pod behind it (ITL-1121), so it
    takes no lease of that pod's database: it runs while another writer holds it, and the
    pod is not called."""
    on_spiral = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "f", writable=True))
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
    _, release = take_lease(SpiralDBKeyedConnector("p", "f", writable=True), "another")
    try:
        _ = node.run()
    finally:
        release()
    assert node.as_table().num_rows == 3
    assert called == []


@pytest.mark.usefixtures("root")
def test_a_cached_source_behind_a_held_table_is_still_leased() -> None:
    """A run checks every source it finds, also behind a held table, and a check can
    write a cached source's cache: its database stays among the run's leased databases."""
    connector = SpiralDBKeyedConnector("p", "g", writable=True)
    cache = ConnectorArrowDatabase(connector)
    node = _twice_over(_held_table_over(_cached(cache.at("c"), _rows())))
    databases = node_run.write_scope_databases([node], load_only=False)
    leased = spiraldb_write_scope.writable_connectors(databases)
    assert any(c is connector for c in leased)


# ----------------------------------------------- independent review of 48aa8c871


def _receipt_job(database: Any, table: pa.Table, observe: Any, label: str) -> Any:
    """A job with one tracked sink over a source of two tags and two data columns."""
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
        pod.process(source, label=label)
    return job


def _receipt_rows(items: list[int]) -> pa.Table:
    """Keep item order and give each item the observable value ``x = 11 * item``."""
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
    """Review B2: a receipt the run's leased database commits during the execution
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
    root: Path, monkeypatch: pytest.MonkeyPatch, entry: str, labels: tuple[str, str]
) -> None:
    """Two tracked sinks of one pod over one source share one invocation log; every
    row is delivered once, as on Delta."""
    observed: dict[str, list[int]] = {}
    checked: dict[str, list[tuple[tuple[str, ...], bytes]]] = {}
    completion_lookup = SideEffectJobNode._completion_lookup  # pyright: ignore[reportPrivateUsage]

    def trace_lookup(node: SideEffectJobNode) -> Callable[[bytes], bool] | None:
        lookup = completion_lookup(node)
        if lookup is None:
            return None
        path = node._table_path  # pyright: ignore[reportPrivateUsage]
        assert path is not None

        def trace(record_id: bytes) -> bool:
            checked.setdefault(node.label, []).append((path, record_id))
            return lookup(record_id)

        return trace

    monkeypatch.setattr(SideEffectJobNode, "_completion_lookup", trace_lookup)
    for name, database in (
        ("spiral", _database()),
        ("delta", DeltaTableDatabase(root / "delta")),
    ):
        found: list[int] = []

        def observe(x: int, y: int, ctx: Any, found: list[int] = found) -> None:
            found.append(x)

        # The same invocation captured twice in one graph is compiled to one node.
        for label in labels:
            job = _receipt_job(database, _receipt_rows([1, 2, 3]), observe, label)
            _ = _run(job, entry)
        observed[name] = sorted(found)
    assert set(checked) == set(labels)
    assert len(checked[labels[0]]) == 3
    assert sorted(checked[labels[0]]) == sorted(checked[labels[1]])
    assert len({path for path, _ in checked[labels[0]]}) == 1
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
def test_a_standalone_ephemeral_node_commits_results_one_at_a_time(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """A node with only an ephemeral store can run and commit each result."""
    database = _database()
    source = _cached(InMemoryArrowDatabase(), _rows(), order=order)
    plain_pod = combine.pod
    assert isinstance(plain_pod, FunctionPod)
    pod = (
        FallThroughPod(plain_pod, ("unit", "trial"))
        if order == "data-tags"
        else plain_pod
    )
    node = FunctionJobNode(pod, source, ephemeral_database=database)
    node.node_config = NodeConfig(is_result_ephemeral=True)
    appended = _result_appends(monkeypatch)

    _ = node.run()

    assert node.as_table().num_rows == 3
    assert appended == [1, 1, 1]
    [path] = database.list_table_paths()
    stored = database.get_all_records(path)
    assert stored is not None and stored.num_rows == 3


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ORDERS)
@pytest.mark.parametrize("target", ["combine", "select"])
def test_a_permanent_result_failure_keeps_the_rows_before_it(
    monkeypatch: pytest.MonkeyPatch, order: str, target: str
) -> None:
    """Review S1: a node run whose batched result append fails permanently writes the
    batch's rows one at a time, in order, up to the failing row: the results and
    pipeline records before it stay, as a node committing every row keeps them, the
    run fails with the row's error, and the lease is released."""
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
    with database_writes([fresh], owner="recovery"):
        pass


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


# ------------------------------------- review of 4715effe3: one preflight (ITL-1871)

# An entry and its keyword arguments: every way a run starts, load-only included.
PREFLIGHT_ENTRIES = [
    ("sync", {}),
    ("run_async", {}),
    ("second node", {}),
    ("sync", {"load_only": True}),
    ("run_async", {"load_only": True}),
]


def _start(job: PipelineJob, entry: str, **kwargs: Any) -> Any:
    """Start a run of ``job`` by ``entry``: ``job.run``, ``run_async``, or the run of
    the node labelled ``second`` (``"second node"``), with ``kwargs`` (``load_only``)."""
    if entry == "second node":
        return job.nodes["second"].run(**kwargs)
    return _run(job, entry, **kwargs)


def _other_rows() -> pa.Table:
    """A second table of two tags and two data columns, a source of its own."""
    rows = _rows()
    return rows.set_column(
        2, rows.schema.field("x"), pa.array([10, 20, 30], pa.int64())
    )


def _other_source() -> ArrowTableSource:
    return ArrowTableSource(
        _other_rows(),
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id="other_trials",
        record_id_columns=["unit", "trial"],
    )


class _SQLiteForCachePathTests(SQLiteConnector):
    """Allow cache construction so the test reaches the path check before any write."""

    @override
    def unstorable_column_reason(
        self, name: str, arrow_type: pa.DataType, *, primary_key: bool
    ) -> str | None:
        if name == SOURCE_RECORDED_AT_COL:
            return None
        return super().unstorable_column_reason(
            name, arrow_type, primary_key=primary_key
        )


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(("entry", "kwargs"), PREFLIGHT_ENTRIES)
def test_an_overdeep_sql_cache_path_is_refused_before_any_lease_or_write(
    entry: str, kwargs: dict[str, Any]
) -> None:
    """A cached source whose cache is on a SQL connector database too deep for its
    path is refused by the run's preflight, naming the cached source, before any
    lease is taken or any table written, in a job that also writes a writable
    SpiralDB database."""
    database = _database()
    deep = ConnectorArrowDatabase(_SQLiteForCachePathTests()).at(*"abcdefgh")
    with PipelineJob(name=JOB, database=database) as job:
        combine.pod(_cached(database, _rows()), label="first")
        combine.pod(
            CachedSource(_other_source(), label="deep cache", cache_database=deep),
            label="second",
        )
    with pytest.raises(ValueError, match=r"'deep cache'.*depth 11 exceeds maximum 10"):
        _start(job, entry, **kwargs)
    assert _database_tables() == [] and _lease_tables() == []
    assert deep.list_table_paths() == []
    assert calls == []


@pytest.mark.parametrize(("entry", "kwargs"), PREFLIGHT_ENTRIES)
def test_an_overdeep_sql_cache_path_is_refused_without_a_writable_database(
    tmp_path: Path, entry: str, kwargs: dict[str, Any]
) -> None:
    """The same refusal on a job with no SpiralDB database at all: the preflight does
    not depend on a writable SpiralDB connector existing."""
    calls.clear()
    database = DeltaTableDatabase(tmp_path / "delta")
    deep = ConnectorArrowDatabase(_SQLiteForCachePathTests()).at(*"abcdefgh")
    with PipelineJob(name=JOB, database=database) as job:
        combine.pod(_cached(database, _rows()), label="first")
        combine.pod(
            CachedSource(_other_source(), label="deep cache", cache_database=deep),
            label="second",
        )
    with pytest.raises(ValueError, match=r"'deep cache'.*depth 11 exceeds maximum 10"):
        _start(job, entry, **kwargs)
    assert database.list_table_paths() == []
    assert deep.list_table_paths() == []
    assert calls == []


def _second_pod(cache: str, database: Any) -> Any:
    """A second function over the first's outputs, caching in ``database``."""

    def second(total: int, ratio: float) -> tuple[float, float]:
        return total + ratio, total - ratio

    return function_pod(output_keys=("sum", "difference"), **{cache: database})(second)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
@pytest.mark.parametrize("backend", ["writable SpiralDB", "SQLite"])
def test_an_overdeep_function_result_path_is_refused_before_any_write(
    cache: str, backend: str
) -> None:
    """A function's own result database (``result_database`` or ``pod_cache_database``)
    too deep for the result table's path (six components under a base of five) is
    refused with the job's own result database, naming the node, before anything is
    computed or written."""
    database = _database()
    if backend == "SQLite":
        own: Any = ConnectorArrowDatabase(SQLiteConnector())
    else:
        own = _database("own")
    pod = _second_pod(cache, own.at(*"abcde"))
    with pytest.raises(ValueError, match=r"'second'.*depth 11 exceeds maximum 10"):
        with PipelineJob(name=JOB, database=database) as job:
            first = combine.pod(_cached(database, _rows()), label="first")
            pod.pod(first, label="second")
        _ = job.run()
    assert _database_tables() == [] and _lease_tables() == []
    assert own.list_table_paths() == []
    assert calls == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async", "select node"])
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
@pytest.mark.parametrize(
    "selected",
    [("sum", "difference"), ("difference", "sum")],
    ids=["given", "reversed"],
)
def test_an_overdeep_result_path_of_a_pod_built_outside_the_job_is_refused(
    entry: str, cache: str, selected: tuple[str, str]
) -> None:
    """A function pod stream built outside the job and passed in caches in a database
    too deep for its result table: the run's preflight refuses it, naming the stream,
    before any lease is taken or anything computed or written, whichever order its
    two selected data columns are named in."""
    database = _database()
    own = _database("own")
    outside = _second_pod(cache, own.at(*"abcde")).pod(
        combine.pod(_other_source(), label="outside first"), label="outside second"
    )
    with PipelineJob(name=JOB, database=database) as job:
        combine.pod(_cached(database, _rows()), label="first")
        SelectDataColumns(list(selected))(outside, label="select")
    with pytest.raises(
        ValueError, match=r"Stream 'outside second'.*depth 11 exceeds maximum 10"
    ):
        if entry == "select node":
            _ = job.nodes["select"].run()
        else:
            _run(job, entry)
    assert _database_tables() == [] and _database_tables("own") == []
    assert _lease_tables() == [] and _lease_tables("own") == []
    assert calls == []


class _DeclaredPolling:
    """A polling implementation declaring an Arrow schema, fetching one batch."""

    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def identity(self) -> Any:
        return ("declared-polling", 1)

    def to_config(self) -> dict[str, Any] | None:
        return None

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> "_DeclaredPolling":
        raise NotImplementedError

    def schema(self) -> pa.Schema | None:
        return self._table.schema

    async def poll(self, cursor: Any = None) -> bool:
        return cursor is None

    async def fetch(self, cursor: Any = None) -> Any:
        from orcapod.types import Cursor

        return Cursor.now(1), self._table

    async def close(self) -> None:
        return None


class _NeverPolled(_DeclaredPolling):
    """A source that can declare its schema but must never be polled."""

    def __init__(self, table: pa.Table, *, declare_schema: bool = True) -> None:
        super().__init__(table)
        self._declare_schema: bool = declare_schema

    @override
    def schema(self) -> pa.Schema | None:
        return super().schema() if self._declare_schema else None

    @override
    async def poll(self, cursor: object = None) -> Never:
        raise AssertionError("polled")

    @override
    async def fetch(self, cursor: object = None) -> Never:
        raise AssertionError("fetched")


@pytest.mark.parametrize("load_only", [False, True])
def test_an_unpolled_source_cache_with_no_declared_schema_checks_path_depth(
    load_only: bool,
) -> None:
    from orcapod.sources import PollingSource

    deep = ConnectorArrowDatabase(_SQLiteForCachePathTests()).at(*"abcdefgh")
    source = PollingSource(
        _NeverPolled(_other_rows(), declare_schema=False),
        tag_columns=["unit", "trial"],
        record_id_columns=["unit", "trial"],
    )
    cached = CachedSource(source, label="deep cache", cache_database=deep)

    with pytest.raises(ValueError, match=r"'deep cache'.*depth 11 exceeds maximum 10"):
        node_run.preflight_run_writes([cached], load_only=load_only)
    assert deep.list_table_paths() == []


@pytest.mark.parametrize("load_only", [False, True])
def test_tag_copy_scope_counts_toward_cache_path_depth(load_only: bool) -> None:
    from orcapod.sources import DerivedSource, PollingSource

    deep = ConnectorArrowDatabase(_SQLiteForCachePathTests()).at(*"abcdefgh")
    source = PollingSource(
        _NeverPolled(_other_rows()),
        tag_columns=["unit", "trial"],
        record_id_columns=["unit", "trial"],
    )
    derived = DerivedSource(
        source,
        source_id="copied_tags",
        tags_as_data={"unit": "unit_copy", "trial": "trial_copy"},
    )
    cached = CachedSource(
        derived, label="deep cache", cache_database=deep, cache_path=("fixed",)
    )

    with pytest.raises(ValueError, match=r"'deep cache'.*depth 11 exceeds maximum 10"):
        node_run.preflight_run_writes([cached], load_only=load_only)
    assert deep.list_table_paths() == []


# Two arrangements of a polling source of two tags and three data columns: the table's
# column order, the tag order and the order of the two selected data columns.
POLLING_ARRANGEMENTS = {
    "given": (False, ["unit", "trial"], ["x", "payload"]),
    "reordered": (True, ["trial", "unit"], ["payload", "x"]),
}


def _arranged(table: pa.Table, reverse: bool) -> pa.Table:
    """``table`` with its columns in reverse order when ``reverse``."""
    return table.select(list(reversed(table.column_names))) if reverse else table


@pytest.mark.parametrize("kind", ["function", "operator"])
def test_bind_checks_the_replacement_content_scoped_path(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The candidate path policy sees the replacement source's instance hash."""
    original = ArrowTableSource(
        _rows(), tag_columns=["unit", "trial"], tag_only_columns=True, source_id="old"
    )
    replacement = ArrowTableSource(
        _rows(2), tag_columns=["unit", "trial"], tag_only_columns=True, source_id="new"
    )
    old_database = InMemoryArrowDatabase()
    database = InMemoryArrowDatabase().at("replacement")
    with PipelineJob(name=JOB, database=old_database) as job:
        if kind == "function":
            combine.pod(original, label="checked")
        else:
            SelectDataColumns(["x", "y"])(original, label="checked")

    slot = next(node for node in job.nodes.values() if isinstance(node, SourceJobNode))
    node = job.nodes["checked"]
    assert isinstance(node, (FunctionJobNode, OperatorJobNode))
    if isinstance(node, OperatorJobNode):
        node.attach_databases(old_database.at(JOB), cache_mode=CacheMode.LOG)
    monkeypatch.setattr(node, "_table_scope", "content_hash")
    monkeypatch.setattr(node, "_node_identity_path_cache", None)
    old_path = node.node_identity_path
    old_attachment = node._pipeline_database  # pyright: ignore[reportPrivateUsage]
    old_generation = slot.binding_generation
    old_modified = slot.last_modified
    paths: list[tuple[str, ...]] = []
    refuse_new_path = True

    def check_path(db: InMemoryArrowDatabase, record_path: tuple[str, ...]) -> None:
        identity_path = record_path[:-1]
        if not any(part.startswith("instance:") for part in identity_path):
            return
        assert db.base_path == ("replacement", JOB)
        paths.append(identity_path)
        if refuse_new_path and identity_path != old_path:
            raise ValueError("replacement path refused")

    monkeypatch.setattr(
        InMemoryArrowDatabase, "require_storable_path", check_path, raising=False
    )
    with pytest.raises(ValueError, match=r"Node 'checked': replacement path refused"):
        job.bind({slot.name: replacement}, database)

    assert job.database is old_database
    assert job.sources[slot.name] is original
    assert slot.bound_source is original
    assert slot.binding_generation == old_generation
    assert slot.last_modified == old_modified
    assert node.node_identity_path == old_path
    assert node._pipeline_database is old_attachment  # pyright: ignore[reportPrivateUsage]

    refuse_new_path = False
    job.bind({slot.name: replacement}, database)
    assert job.database is database
    assert job.sources[slot.name] is replacement
    assert slot.bound_source is replacement
    assert slot.binding_generation == old_generation + 1
    new_path = node.node_identity_path
    assert new_path != old_path
    assert paths == [new_path, new_path]
    attachment = node._pipeline_database  # pyright: ignore[reportPrivateUsage]
    assert attachment is not None
    assert attachment.base_path == ("replacement", JOB)

    job.bind({slot.name: original})
    assert job.sources[slot.name] is original
    assert paths == [new_path, new_path]


def _hash_source(n: int) -> ArrowTableSource:
    """Make a distinct source with the same declared schema."""
    return ArrowTableSource(
        _rows(n),
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id=f"input-{n}",
    )


def _job_for_binding_hashes(
    source: ArrowTableSource, monkeypatch: pytest.MonkeyPatch
) -> tuple[PipelineJob, SourceJobNode, OperatorJobNode]:
    """Build a slot feeding a content-scoped operator and a downstream function."""
    database = InMemoryArrowDatabase()
    with PipelineJob(name=JOB, database=database) as job:
        declaration = SourceNode(
            "input", *source.output_schema(), arrow_schemas=source.arrow_schemas
        )
        selected = SelectDataColumns(["x", "y"])(declaration, label="selected")
        combine.pod(selected, label="out")

    slot = next(node for node in job.nodes.values() if isinstance(node, SourceJobNode))
    job.bind({slot.name: source})
    operator = job.nodes["selected"]
    assert isinstance(operator, OperatorJobNode)
    operator.attach_databases(database.at(JOB), cache_mode=CacheMode.LOG)
    monkeypatch.setattr(operator, "_table_scope", "content_hash")
    monkeypatch.setattr(operator, "_node_identity_path_cache", None)
    return job, slot, operator


def _binding_hashes(job: PipelineJob, slot: SourceJobNode) -> tuple[object, ...]:
    """Read the public hashes and identity chains across the job."""
    return tuple(
        (
            node.pipeline_hash(),
            node.content_hash(),
            node.name_chain(),
            node.source_chain(),
            node.node_hash(),
            hash(node),
        )
        for node in (slot, job.nodes["selected"], job.nodes["out"])
    )


@pytest.mark.parametrize("prime", [False, True], ids=["cold", "warm"])
def test_bind_hashes_match_fresh_jobs(
    monkeypatch: pytest.MonkeyPatch, prime: bool
) -> None:
    """Check candidate identity and compare live hashes after refusal and acceptance."""
    original, replacement = _hash_source(3), _hash_source(2)
    fresh_a, slot_a, operator_a = _job_for_binding_hashes(_hash_source(3), monkeypatch)
    fresh_b, slot_b, operator_b = _job_for_binding_hashes(_hash_source(2), monkeypatch)
    expected_a = _binding_hashes(fresh_a, slot_a)
    expected_b = _binding_hashes(fresh_b, slot_b)
    job, slot, operator = _job_for_binding_hashes(original, monkeypatch)
    if prime:
        assert _binding_hashes(job, slot) == expected_a

    refuse = True
    candidate_reads: list[tuple[object, ...]] = []
    candidate_paths: list[tuple[str, ...]] = []

    def check_path(_db: InMemoryArrowDatabase, path: tuple[str, ...]) -> None:
        if any(part.startswith("instance:") for part in path):
            candidate_paths.append(path[:-1])
            assert slot == slot_b
            candidate_reads.append(_binding_hashes(job, slot))
            if refuse:
                raise ValueError("candidate refused")

    monkeypatch.setattr(
        InMemoryArrowDatabase, "require_storable_path", check_path, raising=False
    )
    database = InMemoryArrowDatabase()
    with pytest.raises(ValueError, match="candidate refused"):
        job.bind({slot.name: replacement}, database)
    assert slot.bound_source is original
    assert _binding_hashes(job, slot) == expected_a
    assert operator.node_identity_path == operator_a.node_identity_path

    refuse = False
    job.bind({slot.name: replacement}, database)
    assert slot.bound_source is replacement
    assert _binding_hashes(job, slot) == expected_b
    assert operator.node_identity_path == operator_b.node_identity_path
    assert candidate_paths == [operator_b.node_identity_path] * 2
    assert candidate_reads == [expected_b] * 2

    job.bind({slot.name: original})
    assert _binding_hashes(job, slot) == expected_a


def test_refused_candidate_does_not_fill_unbound_python_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A structural path check leaves an unbound slot's Python hash intact."""
    original, replacement = _hash_source(3), _hash_source(2)
    _, fresh_slot, _ = _job_for_binding_hashes(original, monkeypatch)
    fresh_slot.bound_source = None
    expected = hash(fresh_slot)
    job, slot, operator = _job_for_binding_hashes(original, monkeypatch)
    slot.bound_source = None
    monkeypatch.setattr(operator, "_table_scope", "pipeline_hash")
    slot_memo: dict[str, ContentHash] = {}
    replacement_memo: dict[str, ContentHash] = {}
    pipeline_memo: dict[str, ContentHash] = {}
    monkeypatch.setattr(slot, "_content_hash_cache", slot_memo)
    monkeypatch.setattr(replacement, "_content_hash_cache", replacement_memo)
    monkeypatch.setattr(operator, "_pipeline_hash_cache", pipeline_memo)

    def check_path(_db: InMemoryArrowDatabase, _path: tuple[str, ...]) -> None:
        # The earlier source consistency check can hash the replacement. Make
        # its live memo cold again to detect writes made by the storage check.
        replacement_memo.clear()
        _ = hash(slot)
        _ = operator.node_identity_path
        raise ValueError("candidate refused")

    monkeypatch.setattr(
        InMemoryArrowDatabase, "require_storable_path", check_path, raising=False
    )
    with pytest.raises(ValueError, match="candidate refused"):
        job.bind({slot.name: replacement}, InMemoryArrowDatabase())
    assert slot.bound_source is None
    assert slot_memo == replacement_memo == pipeline_memo == {}
    assert operator._node_identity_path_cache is None  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(UnboundSourceError):
        _ = slot.content_hash()
    assert hash(slot) == expected


class _StreamProxy:
    """Expose the stream protocol through a wrapper with no base-class ancestry."""

    def __init__(self, source: ArrowTableSource) -> None:
        self._source = source

    def __getattr__(self, name: str) -> Any:
        return getattr(self._source, name)


@pytest.mark.parametrize("wrap_replacement", [False, True], ids=["concrete", "proxy"])
def test_refused_candidate_preserves_protocol_binding_python_hash(
    monkeypatch: pytest.MonkeyPatch, wrap_replacement: bool
) -> None:
    """Refusing a replacement preserves the Python hash of a protocol-backed slot."""
    original, replacement = _hash_source(3), _hash_source(2)
    # The proxy forwards the protocol dynamically via __getattr__.
    wrapped = cast(StreamProtocol, cast(object, _StreamProxy(original)))
    candidate = (
        cast(StreamProtocol, cast(object, _StreamProxy(replacement)))
        if wrap_replacement
        else replacement
    )
    job, slot, _ = _job_for_binding_hashes(original, monkeypatch)
    job.bind({slot.name: wrapped})
    fresh, fresh_slot, _ = _job_for_binding_hashes(original, monkeypatch)
    fresh.bind({fresh_slot.name: wrapped})
    expected = hash(fresh_slot)
    candidate_job, candidate_slot, _ = _job_for_binding_hashes(replacement, monkeypatch)
    candidate_job.bind({candidate_slot.name: candidate})
    expected_candidate = hash(candidate_slot)
    slot_memo: dict[str, ContentHash] = {}
    monkeypatch.setattr(slot, "_content_hash_cache", slot_memo)

    def check_path(_db: InMemoryArrowDatabase, path: tuple[str, ...]) -> None:
        if any(part.startswith("instance:") for part in path):
            assert slot == candidate_slot
            assert hash(slot) == expected_candidate
            raise ValueError("candidate refused")

    monkeypatch.setattr(
        InMemoryArrowDatabase, "require_storable_path", check_path, raising=False
    )
    with pytest.raises(ValueError, match="candidate refused"):
        job.bind({slot.name: candidate}, InMemoryArrowDatabase())
    assert slot.bound_source is wrapped
    assert slot_memo == {}
    assert hash(slot) == expected


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
@pytest.mark.parametrize("order", [("first", "second"), ("second", "first")])
def test_refused_bind_preserves_bindings_and_corrected_retry_attaches_databases(
    entry: str, order: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A storage refusal at the second operator leaves both slots and attachments intact."""

    def source(source_id: str, table: pa.Table) -> ArrowTableSource:
        tags = ["unit", "trial"]
        if order[0] == "second":
            table = _arranged(table, True)
            tags.reverse()
        return ArrowTableSource(
            table,
            tag_columns=tags,
            tag_only_columns=True,
            source_id=source_id,
        )

    table = _rows()
    originals = {name: source(name, table) for name in order}
    marked_field = table.schema.field("x").with_metadata({b"output": b"duration"})
    unsupported = source(
        "unsupported",
        table.set_column(table.schema.get_field_index("x"), marked_field, table["x"]),
    )
    corrected: dict[str, StreamProtocol] = {
        name: source(f"{name}-corrected", table) for name in order
    }
    old_database = InMemoryArrowDatabase()
    old_result_database = InMemoryArrowDatabase()
    old_context = ExecutionContext()
    database = _database()
    result_database = InMemoryArrowDatabase()
    context = ExecutionContext()
    with PipelineJob(
        name=JOB,
        database=old_database,
        result_database=old_result_database,
        execution_context=old_context,
    ) as job:
        for name, original in originals.items():
            SelectDataColumns(["x", "y"])(original, label=f"select-{name}")
        combine.pod(originals["first"], label="combined")

    slots = {
        node.name: node
        for node in job.nodes.values()
        if isinstance(node, SourceJobNode)
    }
    assert set(slots) == set(order)
    operators = {
        node.label.removeprefix("select-"): node
        for node in job.nodes.values()
        if isinstance(node, OperatorJobNode)
    }
    checked_order = tuple(operators)
    assert set(checked_order) == set(order)
    old_attachment = old_database.at(JOB)
    old_state = {
        name: (
            slot.binding_generation,
            slot.last_modified,
            operators[name].content_hash(),
        )
        for name, slot in slots.items()
    }
    checked: list[str] = []
    for name, node in operators.items():
        node.attach_databases(old_attachment, cache_mode=CacheMode.LOG)
        monkeypatch.setattr(originals[name], "_typed_zero_row_table", lambda: None)

        # Arrow metadata changes the synthetic output without changing slot fit.
        def predict_output(
            slot: SourceJobNode = slots[name],
            normal: Callable[[], pa.Table | None] = node._typed_zero_row_table,  # pyright: ignore[reportPrivateUsage]
        ) -> pa.Table | None:
            zero_rows = typed_zero_row_table(slot)
            if zero_rows is None:
                return None
            checked.append(slot.name)
            if zero_rows.schema.field("x").metadata == {b"output": b"duration"}:
                return pa.schema(
                    [pa.field("x", pa.large_list(pa.duration("us")))]
                ).empty_table()
            return normal()

        monkeypatch.setattr(node, "_typed_zero_row_table", predict_output)

    refused = checked_order[-1]
    proposed = dict(corrected)
    proposed[refused] = unsupported
    with pytest.raises(UnstorableColumnError, match=f"select-{refused}.*'x'"):
        job.bind(proposed, database, context, result_database=result_database)

    assert tuple(checked) == checked_order
    assert job.database is old_database
    assert job.result_database is old_result_database
    assert job.execution_context is old_context
    for name, slot in slots.items():
        node = operators[name]
        assert job.sources[name] is originals[name]
        assert slot.bound_source is originals[name]
        assert (slot.binding_generation, slot.last_modified, node.content_hash()) == (
            old_state[name]
        )
        assert node._pipeline_database is old_attachment  # pyright: ignore[reportPrivateUsage]

    job.bind(corrected, database, context, result_database=result_database)
    assert job.database is database
    assert job.result_database is result_database
    assert job.execution_context is context
    for name, slot in slots.items():
        assert job.sources[name] is corrected[name]
        assert slot.bound_source is corrected[name]
        assert slot.binding_generation == old_state[name][0] + 1
        attachment = operators[name]._pipeline_database  # pyright: ignore[reportPrivateUsage]
        assert isinstance(attachment, ConnectorArrowDatabase)
        assert attachment.base_path == (JOB,)
    _run(job, entry)
    assert _database_tables()
    assert result_database.list_table_paths()
    assert old_database.list_table_paths() == []
    assert old_result_database.list_table_paths() == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("arrangement", sorted(POLLING_ARRANGEMENTS))
def test_a_polling_sources_declared_unstorable_column_is_refused_at_attachment(
    arrangement: str,
) -> None:
    """A polling source declaring ``large_list<duration[us]>`` feeds a logging
    operator on a writable SpiralDB database: its declared schema types the
    operator's output before any poll, so attaching the cache refuses the column,
    and nothing is polled, leased or written, in either arrangement of its tags and
    data columns."""
    reverse, tags, selected = POLLING_ARRANGEMENTS[arrangement]
    from orcapod.sources import PollingSource

    payload = pa.array([[1], [2, 3], []], type=pa.large_list(pa.duration("us")))
    table = _arranged(
        _rows().append_column(
            pa.field("payload", payload.type, nullable=False), payload
        ),
        reverse,
    )
    database = _database()

    source = PollingSource(
        _NeverPolled(table), tag_columns=tags, record_id_columns=tags
    )
    with PipelineJob(name=JOB, database=database) as job:
        combine.pod(_cached(database, _rows()), label="first")
        SelectDataColumns(selected)(source, label="second")

    with pytest.raises(UnstorableColumnError, match="payload"):
        job.nodes["second"].attach_databases(
            pipeline_database=database.at(JOB), cache_mode=CacheMode.LOG
        )
    assert _database_tables() == [] and _lease_tables() == []
    assert calls == []


@pytest.mark.parametrize("arrangement", sorted(POLLING_ARRANGEMENTS))
def test_a_polling_sources_zero_row_table_before_a_poll_is_its_declared_one(
    arrangement: str,
) -> None:
    """Before its first poll a polling source with a declared Arrow schema gives the
    zero-row table its first poll gives (types, nullability, every column group),
    and the same public ``arrow_schema()`` (column by column; column order is
    presentation), without polling, in either arrangement of its tags and data
    columns."""
    from orcapod.core.streams.base import typed_zero_row_table
    from orcapod.sources import PollingSource

    reverse, tags, _ = POLLING_ARRANGEMENTS[arrangement]
    payload = pa.array([[1], [2, 3], []], type=pa.large_list(pa.int32()))
    table = _arranged(
        _rows().append_column(
            pa.field("payload", payload.type, nullable=False), payload
        ),
        reverse,
    )

    class _CountedPolling(_DeclaredPolling):
        fetched = 0

        async def fetch(self, cursor: Any = None) -> Any:
            _CountedPolling.fetched += 1
            return await super().fetch(cursor)

    def build() -> PollingSource[int]:
        return PollingSource(
            _CountedPolling(table), tag_columns=tags, record_id_columns=tags
        )

    unpolled = build()
    before = typed_zero_row_table(unpolled)
    declared = unpolled.arrow_schema()
    assert _CountedPolling.fetched == 0
    polled = build()
    _ = polled.as_table()
    after = typed_zero_row_table(polled)
    assert before is not None and after is not None
    assert before.schema == after.schema
    fetched = polled.arrow_schema()
    assert {f.name: f for f in declared} == {f.name: f for f in fetched}
    assert set(declared.names) >= {*tags, "x", "y", "payload"}


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
@pytest.mark.parametrize("backend", ["writable SpiralDB", "SQLite"])
def test_an_overdeep_result_path_of_a_standalone_function_node_is_refused(
    cache: str, backend: str
) -> None:
    """A function job node built on its own (no pipeline, no ephemeral database),
    whose function caches in a database too deep for its result table, is refused by
    its run's preflight, naming the node and the depth, before any lease is taken,
    the function called or any table written (its input's cache included)."""
    from orcapod.core.nodes.function_node import FunctionJobNode

    if backend == "SQLite":
        root_database: Any = ConnectorArrowDatabase(SQLiteConnector())
        cache_database = InMemoryArrowDatabase()
    else:
        root_database = _database("own")
        cache_database = root_database
    node = FunctionJobNode(
        function_pod=_second_pod(cache, root_database.at(*"abcde")).pod,
        input_stream=combine.pod(_cached(cache_database, _rows())),
        label="standalone",
    )
    with pytest.raises(
        ValueError, match=r"Node 'standalone'.*depth 11 exceeds maximum 10"
    ):
        _ = node.run()
    assert root_database.list_table_paths() == []
    assert cache_database.list_table_paths() == []
    assert _database_tables("own") == [] and _lease_tables("own") == []
    assert calls == []


# ------------------- review of 16ca64e4a: the preflight and a set-aside cache path


def _origin_job(rows: pa.Table, tags: list[str]) -> PipelineJob:
    """A job whose ``combine`` node reads a rebindable slot ``trials`` over ``rows``,
    run once, so its node's stored results can be wrapped in a cached source."""
    from orcapod import Pipeline, SourceNode

    source = ArrowTableSource(
        rows, tag_columns=tags, tag_only_columns=True, source_id="trials"
    )
    with Pipeline(name="origin") as pipeline:
        combine.pod(SourceNode.from_stream(source, name="trials"), label="combine")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"trials": source}
    )
    _ = job.run()
    return job


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "run_async"])
@pytest.mark.parametrize("unstorable", ["overdeep SQLite path", "SpiralDB column"])
def test_a_cache_path_set_aside_by_a_rebind_is_not_checked_by_the_preflight(
    entry: str, unstorable: str
) -> None:
    """A cached source over another job's stored results, with a fixed cache path its
    database cannot store (a path too deep for a SQLite database; a duration tag on a
    writable SpiralDB database). Its cache path is used once (a direct read, which
    fails at the write), then the origin's slot is rebound. The rebind sets that path
    aside, so the next run serves the latest live row per lineage and writes no cache
    table. Before the rebind, preflight refuses the run and a direct read fails at its
    write."""
    rows = _rows().append_column(
        pa.field("elapsed", pa.duration("us"), nullable=False),
        pa.array([1, 2, 3], type=pa.duration("us")),
    )
    tags = ["unit", "elapsed", "trial"]
    origin = _origin_job(rows, tags)

    def build() -> tuple[CachedSource, Any, PipelineJob]:
        from orcapod import Pipeline, SourceNode

        if unstorable == "overdeep SQLite path":
            cache: Any = ConnectorArrowDatabase(_SQLiteForCachePathTests()).at(
                *"abcdefghi"
            )
        else:
            cache = _database("cache")
        cached = CachedSource(
            origin.nodes["combine"].as_source(),
            cache_database=cache,
            cache_path=("stored",),
            label="cached results",
        )
        with Pipeline(name="reader") as pipeline:
            slot = SourceNode.from_stream(cached, name="stored")
            SelectDataColumns(["ratio", "total"])(slot, label="selected")
        job = PipelineJob.from_pipeline(
            pipeline, database=InMemoryArrowDatabase(), sources={"stored": cached}
        )
        return cached, cache, job

    error = (
        ValueError if unstorable == "overdeep SQLite path" else UnstorableColumnError
    )
    # Without a rebind the run would write the cache table: refused before writes.
    _, cache, job = build()
    with pytest.raises(error, match="cached results|elapsed"):
        _ = _run(job, entry)
    assert cache.list_table_paths() == []

    # A direct read uses the cache path, and fails at its write as before.
    cached, cache, job = build()
    with pytest.raises(error, match="exceeds maximum|elapsed"):
        _ = cached.as_table()
    other = rows.set_column(
        rows.column_names.index("x"),
        rows.schema.field("x"),
        pa.array([10, 20, 30], pa.int64()),
    )
    origin.bind(
        sources={
            "trials": ArrowTableSource(
                other, tag_columns=tags, tag_only_columns=True, source_id="trials"
            )
        }
    )
    _ = origin.run()
    _ = _run(job, entry)
    # Both bindings share the same upstream lineage. The derived source selects
    # the latest stored result for each row (ITL-1564).
    stored = origin.nodes["combine"].as_source().as_table()["total"].to_pylist()
    totals = job.nodes["selected"].as_table()["total"].to_pylist()
    assert sorted(totals) == sorted(stored) == [15, 26, 37]
    assert cache.list_table_paths() == []
    if unstorable == "SpiralDB column":
        assert _database_tables("cache") == []


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("reject_single_row", [False, True])
def test_node_run_retries_rejected_pipeline_records_in_order(
    monkeypatch: pytest.MonkeyPatch, reject_single_row: bool
) -> None:
    """A failed pipeline append retries its ready rows through the first rejection."""
    from orcapod.errors import OrcapodDatabaseWriteError

    append = fake.FakeKeyedTable.append
    attempts: list[list[bytes]] = []

    def reject(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] == "pdb_v2":
            keys = cast("list[bytes]", batch["__record_id"].to_pylist())
            attempts.append(keys)
            if len(keys) > 1:
                raise fake.SpiralError("rejected batch")
            if reject_single_row and keys == attempts[0][1:2]:
                raise fake.SpiralError("rejected second row")
        return append(table, batch)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", reject)
    node = cast("FunctionJobNode", _job(_database()).nodes["combine"])
    if reject_single_row:
        with pytest.raises(OrcapodDatabaseWriteError, match="rejected second row"):
            _ = node.run()
    else:
        _ = node.run()

    batch, *single_rows = attempts
    assert len(batch) == 3
    assert single_rows == [[key] for key in batch[: 2 if reject_single_row else 3]]
    fresh = _database()
    paths = {path[-1]: path for path in fresh.list_table_paths()}
    results = fresh.get_all_records(paths["rdb_v1"], record_id_column="__record_id")
    records = fresh.get_all_records(paths["pdb_v2"], record_id_column="__record_id")
    assert results is not None and results.num_rows == 3
    assert records is not None
    assert set(records["__record_id"].to_pylist()) == set(
        batch[: 1 if reject_single_row else 3]
    )
    assert set(records["__data_id"].to_pylist()) <= set(
        results["__record_id"].to_pylist()
    )


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("before", ["rdb_v1", "pdb_v2"])
@pytest.mark.parametrize("in_memory_results", [False, True])
def test_interrupted_batched_node_run_withdraws_its_pending_writes(
    monkeypatch: pytest.MonkeyPatch, before: str, in_memory_results: bool
) -> None:
    """An interruption may retain durable results but never leaves run-owned batches."""
    database = _database()
    result_store = InMemoryArrowDatabase() if in_memory_results else database
    job = _job(database, result_database=result_store)
    node = cast("FunctionJobNode", job.nodes["combine"])
    unrelated = ("unrelated", "rdb_v1")
    flush = FunctionJobNode._flush_node_table  # pyright: ignore[reportPrivateUsage]

    def interrupt(
        self: FunctionJobNode,
        store: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        *,
        result: bool = False,
        publish_records: bool = True,
    ) -> None:
        if self is node and path[-1] == before:
            database.add_records(
                unrelated,
                pa.table(
                    {
                        "__record_id": pa.array([b"keep"], pa.large_binary()),
                        "__data_context": [get_default_context().context_key],
                    }
                ),
                record_id_column="__record_id",
            )
            raise KeyboardInterrupt("interrupted between flushes")
        flush(self, store, path, result=result, publish_records=publish_records)

    with monkeypatch.context() as patch:
        patch.setattr(FunctionJobNode, "_flush_node_table", interrupt)
        with pytest.raises(KeyboardInterrupt, match="interrupted between flushes"):
            _ = node.run()

    fresh = _database()
    assert unrelated in database.list_table_paths()
    assert unrelated not in fresh.list_table_paths()
    assert all(path[-1] != "pdb_v2" for path in database.list_table_paths())

    def result_paths(store: ArrowDatabaseProtocol) -> set[tuple[str, ...]]:
        return {
            path
            for path in store.list_table_paths()
            if path[-1] == "rdb_v1" and path != unrelated
        }

    assert bool(result_paths(result_store)) == (before == "pdb_v2")
    with database_writes([database], owner="subsequent caller"):
        result_store.flush()
        if result_store is not database:
            database.flush()
    assert unrelated in fresh.list_table_paths()
    assert all(path[-1] != "pdb_v2" for path in fresh.list_table_paths())
    assert bool(result_paths(result_store)) == (before == "pdb_v2")
