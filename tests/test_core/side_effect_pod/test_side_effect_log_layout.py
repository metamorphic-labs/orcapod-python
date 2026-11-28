"""The side-effect log keeps the delivered row's entry-id preimage and its writer."""

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from orcapod.contexts import get_default_context
from orcapod.core.nodes.source_node import SourceNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import StoredTableSchemaError, UnstorableColumnError
from orcapod.invocation import InvocationContext
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    PipelineJob,
    SyncPipelineOrchestrator,
)
from orcapod.side_effects import SideEffectJobNode, SideEffectPod
from orcapod.sources import ArrowTableSource, PollingSource

ARRANGEMENTS = (("subject", "session", "x", "y"), ("session", "subject", "y", "x"))
FIELDS = {
    "subject": pa.field("subject", pa.large_string(), nullable=False),
    "session": pa.field("session", pa.int32()),
    "x": pa.field("x", pa.int64(), nullable=False),
    "y": pa.field("y", pa.int64(), nullable=False),
}
ROWS = (
    {"subject": "albatross", "session": None, "x": 10, "y": 100},
    {"subject": "petrel", "session": 2, "x": 20, "y": 200},
)
ORCHESTRATORS = (SyncPipelineOrchestrator, AsyncPipelineOrchestrator)
Store = DeltaTableDatabase | InMemoryArrowDatabase


@pytest.fixture(params=["memory", "delta"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Store:
    """Use a real store on each route, including a round trip through Delta."""
    if request.param == "delta":
        return DeltaTableDatabase(tmp_path / "log")
    return InMemoryArrowDatabase()


def _job(
    store: Store,
    arrangement: tuple[str, ...],
    delivered: list[tuple[int, int, int | None]],
) -> PipelineJob:
    """Build a sink whose input has a nullable data-tag and two more data columns."""
    tag_columns = list(arrangement[:2])
    source = ArrowTableSource(
        pa.Table.from_pylist(
            list(ROWS), schema=pa.schema(FIELDS[name] for name in arrangement)
        ),
        source_id="birds",
        tag_columns=tag_columns,
        tag_only_columns=["subject"],
    )

    def deliver(x: int, y: int, session: int | None, ctx: InvocationContext) -> None:
        assert ctx.pipeline_run_id is not None
        delivered.append((x, y, session))

    job = PipelineJob(name="deliveries", database=store)
    with job:
        _ = SideEffectPod(deliver).process(source, label="sink")
    return job


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("arrangement", ARRANGEMENTS)
def test_log_keeps_its_entry_id_preimage(
    store: Store,
    orchestrator: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
    arrangement: tuple[str, ...],
) -> None:
    """The stored rows give their labelled keys again, in either column order."""
    delivered: list[tuple[int, int, int | None]] = []
    job = _job(store, arrangement, delivered)
    _ = job.run(orchestrator=orchestrator())
    node = job.nodes["sink"]
    assert isinstance(node, SideEffectJobNode)
    assert sorted(delivered) == [(10, 100, None), (20, 200, 2)]

    (path,) = store.list_table_paths()
    assert path[-1] == "tdb_v1"
    log = store.get_all_records(path, record_id_column="key")
    assert log is not None
    assert log.num_rows == 2
    tag_names = list(arrangement[:2])
    input_rows = {
        tag.as_dict()["subject"]: (tag, data) for tag, data in node.iter_data()
    }
    tag, _ = input_rows["albatross"]
    system_names = list(tag.system_tags())
    assert len(system_names) == 2
    expected = pa.schema(
        [
            pa.field("key", pa.large_binary()),
            *(FIELDS[name] for name in tag_names),
            *(
                pa.field(name, pa.large_string(), nullable=False)
                for name in system_names
            ),
            pa.field("__input_data_hash", pa.large_binary()),
            pa.field("__pipeline_entry_id", pa.large_binary(), nullable=False),
            pa.field("__node_content_hash", pa.large_binary(), nullable=False),
            pa.field("__pipeline_run_id", pa.large_string()),
            pa.field("__recorded_at", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("__data_context", pa.large_string(), nullable=False),
        ]
    )
    assert log.schema == expected
    assert log.column("key").null_count == 0

    context = get_default_context()
    preimage_columns = [*tag_names, *system_names, "__input_data_hash"]
    for index, recorded in enumerate(log.to_pylist()):
        tag, data = input_rows[recorded["subject"]]
        assert {name: recorded[name] for name in tag_names} == tag.as_dict()
        assert {name: recorded[name] for name in system_names} == tag.system_tags()
        assert recorded["__input_data_hash"] == data.content_hash().to_prefixed_digest()
        assert (
            recorded["__node_content_hash"] == node.content_hash().to_prefixed_digest()
        )
        assert recorded["__pipeline_run_id"]
        assert recorded["__recorded_at"].utcoffset() == timezone.utc.utcoffset(None)
        assert recorded["__data_context"] == data.data_context_key

        preimage = log.select(preimage_columns).slice(index, 1)
        entry_id = context.arrow_hasher.hash_table(preimage).to_prefixed_digest()
        assert entry_id == recorded["__pipeline_entry_id"] == recorded["key"]

    delivered.clear()
    node.clear_cache()
    _ = job.run(orchestrator=orchestrator())
    assert delivered == []
    returned = [tag.as_dict()["subject"] for tag, _ in node.iter_data()]
    assert len(returned) == 2
    assert set(returned) == {"albatross", "petrel"}
    unchanged = store.get_all_records(path, record_id_column="key")
    assert unchanged is not None and unchanged.equals(log)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_old_columns_at_the_current_path_are_refused(
    store: Store,
    orchestrator: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
) -> None:
    """A same-marker table from an unreleased build cannot suppress or repeat deliveries."""
    delivered: list[tuple[int, int, int | None]] = []
    job = _job(store, ARRANGEMENTS[0], delivered)
    node = job.nodes["sink"]
    assert isinstance(node, SideEffectJobNode)
    path = (
        "deliveries",
        "side_effects",
        "deliver",
        f"schema:{node.pipeline_hash().to_hex()}",
        "tdb_v1",
    )
    key = b"arrow_v1:old"
    old_row = pa.table(
        {
            "entry_id": pa.array([key], pa.large_binary()),
            "pipeline_run_id": pa.array(["old-run"], pa.large_string()),
            "executed_at": pa.array(
                [datetime.now(timezone.utc)], pa.timestamp("us", tz="UTC")
            ),
            "__data_context": pa.array(["std:v1:default"], pa.large_string()),
        }
    )
    store.add_record(path, key, old_row)
    store.flush()

    _ = job.run(load_only=True, orchestrator=orchestrator())
    assert len(list(node.iter_data())) == 2
    with pytest.raises(
        StoredTableSchemaError, match="side-effect log.*incompatible columns"
    ):
        _ = job.run(orchestrator=orchestrator())
    assert delivered == []
    unchanged = store.get_all_records(path)
    assert unchanged is not None and unchanged.equals(old_row)


class _StoreWithoutInt32Tags(InMemoryArrowDatabase):
    """A store supporting the log's bookkeeping types but refusing an int32 tag."""

    def require_storable(self, schema: pa.Schema) -> None:
        for field in schema:
            if field.name == "session" and field.type == pa.int32():
                raise UnstorableColumnError(
                    database_kind="test store",
                    column=field.name,
                    arrow_type=field.type,
                    reason="int32 tags are unsupported",
                )


@pytest.mark.parametrize("polling", [False, True], ids=["unbound", "unpolled"])
def test_attach_checks_declared_tag_types_without_reading(polling: bool) -> None:
    """An unbound slot or unpolled source can describe an unsupported tag."""
    tag_schema = pa.schema([FIELDS["subject"], FIELDS["session"]])
    data_schema = pa.schema([FIELDS["x"], FIELDS["y"]])
    impl = MagicMock()
    if polling:
        impl.schema.return_value = pa.schema([*tag_schema, *data_schema])
        stream = PollingSource(
            impl,
            tag_columns=["subject", "session"],
            record_id_columns=["subject"],
            source_id="poll",
        )
    else:
        stream = SourceNode("slot", tag_schema=tag_schema, data_schema=data_schema)

    def deliver(x: int, y: int, ctx: InvocationContext) -> None:
        pytest.fail("attachment delivered a row")

    node = SideEffectJobNode(SideEffectPod(deliver), stream, label="sink")
    database = _StoreWithoutInt32Tags()
    with pytest.raises(
        UnstorableColumnError, match="int32 tags are unsupported"
    ) as info:
        node.attach_databases(database)
    assert info.value.node_label == "sink"
    assert info.value.column == "session"
    assert database.list_table_paths() == []
    impl.poll.assert_not_called()
    impl.fetch.assert_not_called()
