"""Pipeline entries retain the run and recording time of their first write."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import deltalake
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.channels import Channel
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
)
from orcapod.errors import (
    OrcapodDatabaseError,
    OrcapodDatabaseReadError,
    StoredTableSchemaError,
    UnstorableColumnError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.observer import NoOpObserver
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.sources import DictSource
from orcapod.system_constants import (
    PIPELINE_DB_SCHEMA_VERSION,
    RESULT_DB_SCHEMA_VERSION,
)
from orcapod.types import NodeConfig
from tests.test_databases.test_connector_arrow_database import MockDBConnector

RUN_ID = "__pipeline_run_id"
RECORDED_AT = "__recorded_at"
INSTANCE = "__pipeline_instance_id"
RECORD_ID = "__record_id"
ORCHESTRATORS = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}


@function_pod(output_keys=("total", "doubled"))
def summarize(x: int, y: int) -> tuple[int, int]:
    """Compute two columns from two inputs."""
    return x + y, 2 * y


def source(count: int = 2, *, reverse: bool = False) -> DictSource:
    """Build rows with two tags and two data columns."""
    rows = [
        {"site": f"site_{i}", "group": f"group_{i % 2}", "x": i, "y": i + 10}
        for i in range(count)
    ]
    return DictSource(
        [dict(reversed(tuple(row.items()))) for row in rows] if reverse else rows,
        tag_columns=["group", "site"] if reverse else ["site", "group"],
        tag_only_columns=True,
        source_id="record_metadata_source",
    )


def job_and_node(
    store: ArrowDatabaseProtocol,
    *,
    count: int = 2,
    reverse: bool = False,
    ephemeral: InMemoryArrowDatabase | None = None,
    result_database: ArrowDatabaseProtocol | None = None,
) -> tuple[PipelineJob, FunctionJobNode]:
    """Build a fresh job over the same function and pipeline table."""
    job = PipelineJob(
        name="record_metadata", database=store, result_database=result_database
    )
    with job:
        _ = summarize.pod(source(count, reverse=reverse), label="summarize")
    if ephemeral is not None:
        job.set_ephemeral_database(ephemeral)
        job.apply_node_config(NodeConfig(is_result_ephemeral=True))
    node = job.nodes_by_label["summarize"]
    assert isinstance(node, FunctionJobNode)
    return job, node


def pipeline_path(store: ArrowDatabaseProtocol) -> tuple[str, ...]:
    """Find this test's one pipeline table."""
    (path,) = [
        path
        for path in store.list_table_paths()
        if path[-1] == PIPELINE_DB_SCHEMA_VERSION
    ]
    return path


def pipeline_rows(store: ArrowDatabaseProtocol) -> pa.Table:
    """Read the pipeline table with stable ordering and its physical row ID.

    Rows of one site are in the order they were recorded (ITL-1471: the recording
    time tells the records of one instance apart).
    """
    table = store.get_all_records(pipeline_path(store), record_id_column=RECORD_ID)
    assert table is not None
    return _recorded_order(table)


def _recorded_order(table: pa.Table) -> pa.Table:
    """Sort by site, then by recording time when the table has one."""
    if RECORDED_AT in table.column_names:
        return table.sort_by([("site", "ascending"), (RECORDED_AT, "ascending")])
    return table.sort_by([("site", "ascending")])


class RunObserver(NoOpObserver):
    """Capture the same identifier reported to callers at job start."""

    run_id: str | None = None

    def on_run_start(self, run_id: str, pipeline_uri: str = "") -> None:
        """Keep the ID of the job run."""
        self.run_id = run_id


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("operation", ["get_table_names", "get_column_info"])
def test_connector_schema_lookup_failure_stops_run_under_continue(
    orchestrator: str, operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unavailable connector during preflight must fail the run."""
    connector = MockDBConnector()
    store = ConnectorArrowDatabase(connector)
    results = InMemoryArrowDatabase()
    initial, _ = job_and_node(store, result_database=results)
    _ = initial.run()
    (result_path,) = results.list_table_paths()
    original_results = results.get_all_records(result_path)
    assert original_results is not None

    writer, node = job_and_node(store, count=3, result_database=results)
    original_lookup = ConnectorArrowDatabase.get_table_schema

    def disconnected(*args: object, **kwargs: object) -> None:
        """Fail schema introspection for this lookup."""
        raise ConnectionError("connector unavailable")

    def lookup(view: ConnectorArrowDatabase, path: tuple[str, ...]) -> pa.Schema | None:
        """Inject failure only at schema preflight, after cached rows can be read."""
        with monkeypatch.context() as patch:
            patch.setattr(connector, operation, disconnected)
            return original_lookup(view, path)

    monkeypatch.setattr(ConnectorArrowDatabase, "get_table_schema", lookup)
    with pytest.raises(OrcapodDatabaseReadError, match="connector unavailable") as info:
        _ = writer.run(
            orchestrator=ORCHESTRATORS[orchestrator](error_policy="continue")
        )
    assert info.value.record_path == (
        "record_metadata",
        *node.node_identity_path,
        PIPELINE_DB_SCHEMA_VERSION,
    )
    assert isinstance(info.value.__cause__, ConnectionError)
    remaining = results.get_all_records(result_path)
    assert remaining is not None and remaining.equals(original_results)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_separate_result_store_keeps_recording_metadata_in_the_pipeline(
    orchestrator: str,
) -> None:
    """Two jobs sharing results each record the ID of their own run."""
    results = InMemoryArrowDatabase()
    first_run_id = None
    original_result = None
    for computed in (True, False):
        store = InMemoryArrowDatabase()
        job, node = job_and_node(store, result_database=results)
        observer = RunObserver()
        _ = job.run(orchestrator=ORCHESTRATORS[orchestrator](), observer=observer)
        assert observer.run_id and observer.run_id != first_run_id
        (path,) = store.list_table_paths()
        assert path[-1] == PIPELINE_DB_SCHEMA_VERSION
        entries = pipeline_rows(store)
        assert entries[RUN_ID].to_pylist() == [observer.run_id] * 2
        assert entries[RECORDED_AT].null_count == 0
        assert entries["__computed"].to_pylist() == [computed] * 2
        joined = node.get_all_records(columns={"meta": True})
        assert joined is not None
        assert joined[RUN_ID].to_pylist() == [observer.run_id] * 2

        (result_path,) = results.list_table_paths()
        assert result_path[-1] == RESULT_DB_SCHEMA_VERSION
        result = results.get_all_records(result_path)
        assert result is not None and result.num_rows == 2
        assert (
            RUN_ID not in result.column_names and RECORDED_AT not in result.column_names
        )
        if computed:
            first_run_id = observer.run_id
            original_result = result
        else:
            assert original_result is not None and result.equals(original_result)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("ephemeral", [False, True], ids=["persistent", "ephemeral"])
def test_job_records_keep_their_original_metadata(
    orchestrator: str, ephemeral: bool
) -> None:
    """Fresh writes, reuses, load-only misses and lost results have distinct behavior."""
    store = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase() if ephemeral else None
    run = ORCHESTRATORS[orchestrator]
    first, node = job_and_node(store, ephemeral=results)
    observer = RunObserver()
    before = datetime.now(timezone.utc)
    _ = first.run(orchestrator=run(), observer=observer)
    after = datetime.now(timezone.utc)
    assert observer.run_id

    original = pipeline_rows(store)
    assert original.schema.field(RUN_ID) == pa.field(RUN_ID, pa.large_string())
    assert original.schema.field(RECORDED_AT) == pa.field(
        RECORDED_AT, pa.timestamp("us", tz="UTC"), nullable=False
    )
    assert original[RUN_ID].to_pylist() == [observer.run_id] * 2
    assert "__pipeline_recomputation_index" not in original.column_names
    original_times = cast(list[datetime], original[RECORDED_AT].to_pylist())
    assert all(before <= recorded <= after for recorded in original_times)

    joined = node.get_all_records(columns={"meta": True})
    assert joined is not None
    assert (
        joined.sort_by("site")
        .select([RUN_ID, RECORDED_AT])
        .equals(original.select([RUN_ID, RECORDED_AT]))
    )
    assert sorted(zip(joined["total"].to_pylist(), joined["doubled"].to_pylist())) == [
        (10, 20),
        (12, 22),
    ]
    plain = node.get_all_records()
    assert plain is not None and RUN_ID not in plain.column_names

    second, _ = job_and_node(store, reverse=True, ephemeral=results)
    _ = second.run(orchestrator=run())
    assert pipeline_rows(store).equals(original)

    load, _ = job_and_node(store, count=3, reverse=True, ephemeral=results)
    loaded = load.run(orchestrator=run(), load_only=True)
    assert loaded.nodes_by_label["summarize"].reused == 2
    assert pipeline_rows(store).equals(original)

    if ephemeral:
        recompute, _ = job_and_node(store, ephemeral=InMemoryArrowDatabase())
        next_run = RunObserver()
        before_recompute = datetime.now(timezone.utc)
        _ = recompute.run(orchestrator=run(), observer=next_run)
        after_recompute = datetime.now(timezone.utc)
        assert next_run.run_id and next_run.run_id != observer.run_id
        records = pipeline_rows(store)
        # The first run's rows are untouched; each recompute is a new row of the
        # same instance, keyed by its new result id.
        assert records.filter(pc.field(RUN_ID) == observer.run_id).equals(original)
        new = records.filter(pc.field(RUN_ID) == next_run.run_id)
        assert new.num_rows == 2 and records.num_rows == 4
        assert new[INSTANCE].to_pylist() == original[INSTANCE].to_pylist()
        assert set(new[RECORD_ID].to_pylist()).isdisjoint(
            original[RECORD_ID].to_pylist()
        )
        assert new[RUN_ID].to_pylist() == [next_run.run_id] * 2
        new_times = cast(list[datetime], new[RECORDED_AT].to_pylist())
        assert all(
            before_recompute <= recorded <= after_recompute for recorded in new_times
        )


async def execute_standalone_async(
    node: FunctionJobNode, stream: StreamProtocol
) -> int:
    """Run the standalone node through its channel interface."""
    rows = list(stream.iter_data())
    inputs = Channel[tuple[TagProtocol, DataProtocol]](buffer_size=len(rows))
    outputs = Channel[tuple[TagProtocol, DataProtocol]](buffer_size=len(rows))
    for row in rows:
        await inputs.writer.send(row)
    await inputs.writer.close()
    await node.async_execute(inputs.reader, outputs.writer)
    return len([row async for row in outputs.reader])


def execute_standalone(
    node: FunctionJobNode, stream: StreamProtocol, orchestrator: str
) -> int:
    """Execute over the supplied rows without changing the node's path."""
    if orchestrator == "async":
        return asyncio.run(execute_standalone_async(node, stream))
    return len(list(node.execute(stream).iter_data()))


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_standalone_nodes_with_a_separate_result_database(orchestrator: str) -> None:
    """Both newly computed and reused results get a null standalone run ID."""
    results = InMemoryArrowDatabase()
    pod = summarize.pod
    assert isinstance(pod, FunctionPod)
    for computed in (True, False):
        store = InMemoryArrowDatabase()
        stream = source(reverse=not computed)
        node = FunctionJobNode(
            function_pod=pod,
            input_stream=stream,
            pipeline_database=store,
            result_database=results,
        )
        if orchestrator == "async":
            assert asyncio.run(execute_standalone_async(node, stream)) == 2
            results.flush()
            store.flush()
        else:
            _ = node.run()

        assert len(results.list_table_paths()) == 1
        table = pipeline_rows(store)
        assert table[RUN_ID].to_pylist() == [None, None]
        assert table[RECORDED_AT].null_count == 0
        assert table["__computed"].to_pylist() == [computed, computed]
        joined = node.get_all_records(all_info=True)
        assert joined is not None and joined[RUN_ID].to_pylist() == [None, None]


@pytest.mark.parametrize("column", [RUN_ID, RECORDED_AT])
def test_attach_checks_pipeline_metadata_support(column: str) -> None:
    """A pipeline database can refuse either field before the node runs."""

    class RejectsColumn(InMemoryArrowDatabase):
        """Reject writes of one pipeline metadata column."""

        def require_storable(self, schema: pa.Schema) -> None:
            """Raise when the column appears in an attached table's schema."""
            if column in schema.names:
                raise UnstorableColumnError(
                    database_kind=type(self).__name__,
                    column=column,
                    arrow_type=schema.field(column).type,
                    reason="unsupported by this test database",
                )

    pod = summarize.pod
    assert isinstance(pod, FunctionPod)
    node = FunctionJobNode(function_pod=pod, input_stream=source())
    with pytest.raises(UnstorableColumnError) as info:
        node.attach_databases(RejectsColumn(), result_database=InMemoryArrowDatabase())
    assert info.value.column == column and info.value.node_label == node.label


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize(
    "variant", ["nonempty", "empty", "wrong-type", "nullable-time", "required-run-id"]
)
def test_pipeline_table_with_incompatible_schema_must_be_rebuilt(
    orchestrator: str, variant: str, tmp_path: Path
) -> None:
    """Refuse an append even when the backend allows schema evolution."""
    store = InMemoryArrowDatabase()
    job, _ = job_and_node(store)
    _ = job.run()
    path = pipeline_path(store)
    current = pipeline_rows(store)
    if variant == "wrong-type":
        legacy = current.set_column(
            current.schema.get_field_index(RECORDED_AT),
            pa.field(RECORDED_AT, pa.int64(), nullable=False),
            pa.array([0, 1], type=pa.int64()),
        )
    elif variant == "nullable-time":
        time = current.schema.field(RECORDED_AT)
        legacy = current.set_column(
            current.schema.get_field_index(RECORDED_AT),
            time.with_nullable(True),
            pa.nulls(current.num_rows, type=time.type),
        )
    elif variant == "required-run-id":
        run_id = current.schema.field(RUN_ID)
        legacy = current.set_column(
            current.schema.get_field_index(RUN_ID),
            run_id.with_nullable(False),
            current[RUN_ID],
        )
    else:
        legacy = current.drop([RUN_ID, RECORDED_AT])
    destination = DeltaTableDatabase(tmp_path, allow_schema_evolution=True)
    destination.add_records(path, legacy, record_id_column=RECORD_ID, flush=True)
    if variant == "empty":
        delta = deltalake.DeltaTable(str(tmp_path.joinpath(*path)))
        _ = delta.delete()
        assert (
            deltalake.DeltaTable(str(tmp_path.joinpath(*path)))
            .to_pyarrow_table()
            .num_rows
            == 0
        )
        destination = DeltaTableDatabase(tmp_path, allow_schema_evolution=True)

    writer, _ = job_and_node(destination, count=3)
    with pytest.raises((OrcapodDatabaseError, ExceptionGroup)) as info:
        _ = writer.run(orchestrator=ORCHESTRATORS[orchestrator]())
    error = info.value
    if isinstance(error, ExceptionGroup):
        (error,) = OrcapodDatabaseError.in_group(error)
    assert "Rebuild the pipeline table" in str(error)
    if variant == "wrong-type":
        assert f"{RECORDED_AT} has type int64, expected timestamp[us, tz=UTC]" in str(
            error
        )
    elif variant == "nullable-time":
        assert f"{RECORDED_AT} is nullable, expected non-nullable" in str(error)
    elif variant == "required-run-id":
        assert f"{RUN_ID} is non-nullable, expected nullable" in str(error)
    else:
        assert RUN_ID in str(error) and RECORDED_AT in str(error)
    if variant == "empty":
        assert destination.get_all_records(path) is None
    else:
        assert pipeline_rows(destination).equals(legacy)
    assert destination.list_table_paths() == [path]


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("flush", [False, True], ids=["queued", "committed"])
@pytest.mark.parametrize("backend", ["memory", "delta", "connector"])
def test_legacy_schema_is_refused_before_evaluation(
    orchestrator: str,
    flush: bool,
    backend: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An incompatible schema shared across views prevents calls and result writes."""
    seed = InMemoryArrowDatabase()
    pod = summarize.pod
    assert isinstance(pod, FunctionPod)
    stream = source()
    seeder = FunctionJobNode(pod, stream, pipeline_database=seed)
    _ = seeder.run()
    path = pipeline_path(seed)
    legacy = pipeline_rows(seed).drop([RUN_ID, RECORDED_AT])

    root: ArrowDatabaseProtocol
    if backend == "delta":
        root = DeltaTableDatabase(tmp_path)
    elif backend == "connector":
        root = ConnectorArrowDatabase(MockDBConnector())
    else:
        root = InMemoryArrowDatabase()
    root.at("pipeline").add_records(
        path, legacy, record_id_column=RECORD_ID, flush=flush
    )
    pipeline = root.at("pipeline")
    results = InMemoryArrowDatabase()
    writer = FunctionJobNode(
        pod, stream, pipeline_database=pipeline, result_database=results
    )
    data_function = pod.data_function

    def unexpected_call(*args: object, **kwargs: object) -> None:
        """Fail if the schema check lets the function evaluate."""
        pytest.fail("The function evaluated before the pipeline schema was refused")

    monkeypatch.setattr(data_function, "call", unexpected_call)
    monkeypatch.setattr(data_function, "async_call", unexpected_call)
    with pytest.raises((OrcapodDatabaseError, ExceptionGroup)) as info:
        _ = execute_standalone(writer, stream, orchestrator)
    error = info.value
    if isinstance(error, ExceptionGroup):
        (error,) = OrcapodDatabaseError.in_group(error)
    assert "Rebuild the pipeline table" in str(error)
    assert RUN_ID in str(error) and RECORDED_AT in str(error)
    assert results.list_table_paths() == []
    retained = pipeline.get_all_records(path, record_id_column=RECORD_ID)
    assert retained is not None
    assert _recorded_order(retained).equals(legacy)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_the_same_node_refuses_a_restored_prerelease_schema(
    orchestrator: str, tmp_path: Path
) -> None:
    """Restoring version zero replaces the schema under a live writer."""
    store = InMemoryArrowDatabase()
    job, _ = job_and_node(store)
    _ = job.run()
    path = pipeline_path(store)
    current = pipeline_rows(store)
    legacy = current.drop([RUN_ID, RECORDED_AT])
    destination = DeltaTableDatabase(tmp_path, allow_schema_evolution=True)
    destination.add_records(path, legacy, record_id_column=RECORD_ID, flush=True)

    uri = str(tmp_path.joinpath(*path))
    deltalake.write_deltalake(uri, current, mode="overwrite", schema_mode="overwrite")
    destination = DeltaTableDatabase(tmp_path, allow_schema_evolution=True)
    writer, node = job_and_node(destination)
    _ = writer.run(orchestrator=ORCHESTRATORS[orchestrator]())
    delta = deltalake.DeltaTable(uri)
    _ = delta.restore(0)

    node.clear_cache()
    with pytest.raises((OrcapodDatabaseError, ExceptionGroup)) as info:
        _ = execute_standalone(node, source(3), orchestrator)
    error = info.value
    if isinstance(error, ExceptionGroup):
        (error,) = OrcapodDatabaseError.in_group(error)
    assert "Rebuild the pipeline table" in str(error)
    assert RUN_ID in str(error) and RECORDED_AT in str(error)
    restored = deltalake.DeltaTable(uri).to_pyarrow_table()
    assert restored.num_rows == legacy.num_rows
    assert (
        RUN_ID not in restored.column_names and RECORDED_AT not in restored.column_names
    )


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("backend", ["memory", "delta"])
@pytest.mark.parametrize("full_flush", [False, True], ids=["batch", "full"])
def test_commit_refuses_legacy_schema_restored_after_queueing(
    orchestrator: str,
    backend: str,
    full_flush: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The commit checks the table it publishes to, even after a successful preflight."""
    seed = InMemoryArrowDatabase()
    first, _ = job_and_node(seed)
    _ = first.run()
    path = pipeline_path(seed)
    current = pipeline_rows(seed)
    legacy = current.drop([RUN_ID, RECORDED_AT])
    if backend == "delta":
        store: ArrowDatabaseProtocol = DeltaTableDatabase(tmp_path)
        store.add_records(path, legacy, record_id_column=RECORD_ID, flush=True)
        uri = str(tmp_path.joinpath(*path))
        deltalake.write_deltalake(
            uri, current, mode="overwrite", schema_mode="overwrite"
        )
        for result_path in seed.list_table_paths():
            if result_path != path:
                results = seed.get_all_records(result_path, record_id_column=RECORD_ID)
                assert results is not None
                store.add_records(
                    result_path, results, record_id_column=RECORD_ID, flush=True
                )
    else:
        store = seed

    writer, node = job_and_node(store, count=3)
    assert writer.nodes_by_label["summarize"] is node
    assert execute_standalone(node, source(3), orchestrator) == 3
    assert pipeline_rows(store).num_rows == 3
    if backend == "delta":
        delta = deltalake.DeltaTable(str(tmp_path.joinpath(*path)))
        assert delta.to_pyarrow_table().num_rows == 2
        _ = delta.restore(0)
    else:
        monkeypatch.setitem(
            seed._tables,
            "/".join(path),
            legacy,  # pyright: ignore[reportPrivateUsage]  # simulate replacing a table underneath the queue
        )

    def flush() -> None:
        """Exercise both a table-scoped commit and a flush of the whole database."""
        if full_flush:
            store.flush()
        else:
            store.flush_batch(path)

    with pytest.raises(StoredTableSchemaError, match="Rebuild the pipeline table"):
        flush()
    assert pipeline_rows(store).equals(legacy)
    flush()  # The refused batch must not be retried.
    assert pipeline_rows(store).equals(legacy)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("existing", [False, True], ids=["new", "existing"])
def test_pipeline_schema_opens_do_not_grow_with_rows(
    orchestrator: str, existing: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preflight opens one metadata snapshot and the flush uses its own snapshot."""
    original = deltalake.DeltaTable.__init__
    original_schema = DeltaTableDatabase.get_table_schema
    counts: list[tuple[int, int]] = []
    for count in (3, 63):
        store = DeltaTableDatabase(tmp_path / str(count))
        if existing:
            initial, _ = job_and_node(store)
            _ = initial.run()
        job, node = job_and_node(store, count=count)
        opens = 0
        schema_reads = 0

        def observe(table: deltalake.DeltaTable, uri: str, **options: object) -> None:
            """Count pipeline log opens for reads, preflight and commits."""
            nonlocal opens
            if Path(uri).name == PIPELINE_DB_SCHEMA_VERSION:
                opens += 1
            original(table, uri, **options)  # pyright: ignore[reportArgumentType]  # forward Delta's unchanged keyword arguments

        def observe_schema(
            database: DeltaTableDatabase, path: tuple[str, ...]
        ) -> pa.Schema | None:
            """Count preflight schema lookups separately from commit snapshots."""
            nonlocal schema_reads
            if path[-1] == PIPELINE_DB_SCHEMA_VERSION:
                schema_reads += 1
            return original_schema(database, path)

        with monkeypatch.context() as patch:
            patch.setattr(deltalake.DeltaTable, "__init__", observe)
            patch.setattr(DeltaTableDatabase, "get_table_schema", observe_schema)
            _ = job.run(
                orchestrator=ORCHESTRATORS[orchestrator](), commit_every_rows=100
            )
        assert node.as_table().num_rows == count
        counts.append((schema_reads, opens))
    assert counts[0][0] == counts[1][0] == 1
    assert counts[0][1] == counts[1][1]


@function_pod(output_keys="total")
def nullable_total(x: int, y: int) -> int | None:
    """Return a null output value for these positive inputs."""
    return x + y if y < 0 else None


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize(
    "produces_output", [False, True], ids=["no-output", "null-value"]
)
def test_pipeline_record_requires_an_output(
    orchestrator: str, produces_output: bool
) -> None:
    """An absent output produces no entry, while a null output value does."""
    store = InMemoryArrowDatabase()
    job = PipelineJob(name="record_metadata", database=store)
    with job:
        _ = nullable_total.pod(source(), label="filtered")
    data_function = nullable_total.pod.data_function
    assert isinstance(data_function, PythonDataFunction)
    data_function.set_active(produces_output)
    try:
        _ = job.run(orchestrator=ORCHESTRATORS[orchestrator]())
    finally:
        data_function.set_active()
    if produces_output:
        assert pipeline_rows(store).num_rows == 2
    else:
        assert store.list_table_paths() == []


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_identical_inputs_without_system_tags(orchestrator: str) -> None:
    """Two copies of one input are one instance, with one row per result.

    Sync reuses the first entry: one row. Async can schedule both copies as misses
    before either result is stored; when each then computed its own result, each
    has its own record id and both rows are stored, and when the second took the
    first's result, the second write is the same record and is skipped. Which of
    the two happens depends on scheduling, so both are accepted on the async path.
    """
    table = source().as_table().select(["site", "group", "x", "y"]).take([0, 0])
    stream = ArrowTableStream(table, tag_columns=["site", "group"])
    store = InMemoryArrowDatabase()
    pod = summarize.pod
    assert isinstance(pod, FunctionPod)
    node = FunctionJobNode(pod, stream, pipeline_database=store)
    assert execute_standalone(node, stream, orchestrator) == 2
    stored = pipeline_rows(store)
    assert stored.num_rows in ((1,) if orchestrator == "sync" else (1, 2))
    assert len(set(stored[INSTANCE].to_pylist())) == 1
    assert len(set(stored["__data_id"].to_pylist())) == stored.num_rows
