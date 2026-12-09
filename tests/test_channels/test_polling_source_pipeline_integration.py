"""Integration tests: PollingSource bound into PipelineJob + AsyncPipelineOrchestrator.

Verifies that the async polling loop runs (not just a static snapshot) when
a PollingSource is bound as the data source for a PipelineJob and executed
via the async orchestrator.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import ClassVar

import pytest
from typing_extensions import override

from orcapod import function_pod
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources.cached_source import CachedSource
from orcapod.core.sources.polling_source import PollingSource
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import UnboundSourceError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.pipeline.job import PipelineJob
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.types import Cursor, PollingConfig, Schema


# ---------------------------------------------------------------------------
# Shared fake impl — two-batch DynamicSourceProtocol
# ---------------------------------------------------------------------------


def _database_of(job: PipelineJob) -> ArrowDatabaseProtocol:
    """Return the job's database, which every job in this file has."""
    database = job.database
    assert database is not None
    return database


class _TwoBatchImpl:
    """Serves exactly 2 batches then reports no new data.

    batch 0: id=1, val=10
    batch 1: id=2, val=20
    """

    _BATCHES: ClassVar[list[dict[str, list[int]]]] = [
        {"id": [1], "val": [10]},
        {"id": [2], "val": [20]},
    ]

    def identity(self) -> str:
        return type(self).__name__

    def to_config(self):
        return None

    @classmethod
    def from_config(cls, config):
        return cls()

    def schema(self) -> Schema:
        return Schema({"id": int, "val": int})

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        idx = cursor.value if cursor is not None else 0
        return idx < len(self._BATCHES)

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], dict[str, list[int]]]:
        idx = cursor.value if cursor is not None else 0
        if idx >= len(self._BATCHES):
            return Cursor(value=idx), {}
        return Cursor(value=idx + 1), self._BATCHES[idx]

    async def close(self):
        pass


class _KeyedBatchImpl(_TwoBatchImpl):
    """Two composite-key batches whose shared first key is a pod input."""

    _BATCHES: ClassVar[list[dict[str, list[int]]]] = [
        {"sid": [3], "event": [event], "val": [val], "offset": [2]}
        for event, val in ((1, 10), (2, 20))
    ]

    @override
    def schema(self) -> Schema:
        return Schema({"sid": int, "event": int, "val": int, "offset": int})


class _SingleKeyImpl(_TwoBatchImpl):
    """One batch for the single-key function binding regression."""

    _BATCHES: ClassVar[list[dict[str, list[int]]]] = [{"sid": [3], "val": [10]}]

    @override
    def schema(self) -> Schema:
        return Schema({"sid": int, "val": int})


# ---------------------------------------------------------------------------
# Downstream function pod used by integration tests
# ---------------------------------------------------------------------------


@function_pod(output_keys="doubled")
def _double_val(val: int) -> int:
    """Doubles the incoming value — used to produce a queryable DB record."""
    return val * 2


@function_pod(output_keys="score")
def _score(sid: int, val: int) -> int:
    """Read the polling key alongside an ordinary data column."""
    return sid + val


def test_pod_reads_polling_key_by_default() -> None:
    src = PollingSource(_SingleKeyImpl(), tag_columns="sid", record_id_columns="sid")
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        _ = _score.pod(src, label="scored")

    _ = job.run()

    assert src.to_config()["tag_only_columns"] == []
    assert job.nodes["scored"].as_table().to_pylist() == [{"sid": 3, "score": 13}]


@pytest.mark.parametrize("tag_columns", [("sid", "event"), ("event", "sid")])
def test_saved_job_restores_polling_key_roles(
    tmp_path: Path, tag_columns: tuple[str, str]
) -> None:
    src = PollingSource(
        _KeyedBatchImpl(),
        tag_columns=tag_columns,
        record_id_columns=["sid", "event"],
        tag_only_columns=["event"],
        polling_config=PollingConfig(interval=0.02, duration=0.1),
        source_id="keyed",
    )
    job = PipelineJob(database=DeltaTableDatabase(tmp_path / "store"))
    with job:
        _ = _score.pod(src, label="scored")
    _ = job.run(orchestrator=AsyncPipelineOrchestrator())
    path = tmp_path / "job.json"
    job.save(path)

    saved = json.loads(path.read_text())
    config = saved["bindings"]["sources"]["keyed"]
    assert config["tag_only_columns"] == ["event"]
    loaded = PipelineJob.load(path)
    tags, data = loaded.nodes["keyed"].keys()
    assert set(tags) == set(tag_columns)
    assert set(data) == {"sid", "val", "offset"}

    # Loading a job leaves user-written polling implementations unbound.
    with pytest.raises(UnboundSourceError):
        next(iter(loaded.nodes["keyed"].iter_data()))
    rebuilt = PollingSource.from_config(config)
    assert rebuilt.keys() == (tag_columns, ("sid", "val", "offset"))
    loaded.bind(sources={"keyed": rebuilt})
    assert loaded.nodes["keyed"].content_hash() == job.nodes["keyed"].content_hash()
    assert loaded.nodes["keyed"].pipeline_hash() == job.nodes["keyed"].pipeline_hash()

    _ = loaded.run(load_only=True, orchestrator=AsyncPipelineOrchestrator())

    rows = loaded.nodes["scored"].as_table().sort_by("event").to_pylist()
    assert rows == [
        {"sid": 3, "event": 1, "score": 13},
        {"sid": 3, "event": 2, "score": 23},
    ]


@pytest.mark.parametrize(
    ("tag_only_columns", "message"),
    [
        (None, "has no tag_only_columns"),
        (True, r"makes \[\] data-tags, but its slot's saved schema declares \['sid'\]"),
        (["unknown"], r"tag_only_columns \['unknown'\] are not in tag_columns"),
        (
            ["sid"],
            r"makes \['event'\] data-tags, but its slot's saved schema declares \['sid'\]",
        ),
    ],
    ids=["missing", "all_plain", "unknown_name", "swapped_roles"],
)
def test_saved_polling_job_refuses_invalid_tag_roles(
    saved_polling_job: Path, tag_only_columns: bool | list[str] | None, message: str
) -> None:
    path = saved_polling_job
    saved = json.loads(path.read_text())
    config = saved["bindings"]["sources"]["keyed"]
    if tag_only_columns is None:
        del config["tag_only_columns"]
    else:
        config["tag_only_columns"] = tag_only_columns
    path.write_text(json.dumps(saved))

    with pytest.raises(ValueError, match=f"source 'keyed'.*{message}") as raised:
        PipelineJob.load(path)
    assert str(raised.value).startswith(f"{path}:")


def _save_polling_job(tmp_path: Path, *, cached: bool = False) -> Path:
    """Save a job whose input has a data-tag, a plain tag, and data-only columns."""
    src = PollingSource(
        _KeyedBatchImpl(),
        tag_columns=["sid", "event"],
        record_id_columns=["sid", "event"],
        tag_only_columns=["event"],
        source_id="keyed",
    )
    source = (
        CachedSource(src, cache_database=DeltaTableDatabase(tmp_path / "cache"))
        if cached
        else src
    )
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        _ = _score.pod(source, label="scored")
    path = tmp_path / "job.json"
    job.save(path)
    return path


@pytest.fixture
def saved_polling_job(tmp_path: Path) -> Path:
    return _save_polling_job(tmp_path)


def test_saved_polling_job_refuses_plain_tag_data_column_swap(
    saved_polling_job: Path,
) -> None:
    path = saved_polling_job
    saved = json.loads(path.read_text())
    config = saved["bindings"]["sources"]["keyed"]
    config.update(tag_columns=["sid", "val"], tag_only_columns=["val"])
    path.write_text(json.dumps(saved))

    with pytest.raises(ValueError, match=r"source 'keyed'.*tag_columns") as raised:
        PipelineJob.load(path)
    message = str(raised.value)
    assert message.startswith(f"{path}:")
    assert "'event'" in message and "'val'" in message


@pytest.mark.parametrize("field", ["tag_columns", "tag_only_columns"])
def test_saved_polling_job_refuses_malformed_tag_declaration(
    saved_polling_job: Path, field: str
) -> None:
    path = saved_polling_job
    saved = json.loads(path.read_text())
    config = saved["bindings"]["sources"]["keyed"]
    if field == "tag_columns":
        del config[field]
        config["tag_only_columns"] = ["unknown"]
    else:
        config[field] = None
    path.write_text(json.dumps(saved))

    with pytest.raises(ValueError, match=rf"source 'keyed'.*\b{field}\b") as raised:
        PipelineJob.load(path)
    assert str(raised.value).startswith(f"{path}:")


@pytest.mark.parametrize(
    ("plain_tags", "message"),
    [
        (["unknown"], r"tag_only_columns \['unknown'\] are not in tag_columns"),
        (
            ["sid"],
            r"makes \['event'\] data-tags, but its slot's saved schema declares \['sid'\]",
        ),
    ],
    ids=["unknown_name", "swapped_roles"],
)
def test_saved_cached_polling_job_checks_inner_tag_roles(
    tmp_path: Path, plain_tags: list[str], message: str
) -> None:
    path = _save_polling_job(tmp_path, cached=True)
    saved = json.loads(path.read_text())
    ((slot, config),) = saved["bindings"]["sources"].items()
    config["inner_source"]["tag_only_columns"] = plain_tags
    path.write_text(json.dumps(saved))

    with pytest.raises(ValueError, match=f"source {slot!r}.*{message}") as raised:
        PipelineJob.load(path)
    assert str(raised.value).startswith(f"{path}:")


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestPollingSourcePipelineJobIntegration:
    @pytest.mark.asyncio
    async def test_async_orchestrator_runs_polling_loop(self):
        """PollingSource bound to PipelineJob runs the full async polling loop.

        A static snapshot would process only the first batch (id=1, val=10)
        and produce 1 DB record. The polling loop must process both batches and
        produce 2 DB records.
        """
        src = PollingSource(
            _TwoBatchImpl(),
            tag_columns="id",
            tag_only_columns=True,
            record_id_columns="id",
            polling_config=PollingConfig(
                interval=0.05,
                duration=0.5,
                max_missed_intervals=50,
            ),
            source_id="two_batch_src",
        )

        store = InMemoryArrowDatabase()
        job = PipelineJob(name="polling_integration_test", database=store)
        with job:
            _double_val.pod(src, label="doubled")

        await AsyncPipelineOrchestrator().run_async(job.dag)
        _database_of(job).at(*job._name).flush()
        _database_of(job).at(*job._name).at("_result").flush()

        records = job.nodes["doubled"].get_all_records()
        assert records is not None
        # Both batches must be processed — static snapshot yields only 1 row
        assert records.num_rows == 2, (
            f"Expected 2 rows (one per batch), got {records.num_rows}. "
            "This means only the static snapshot ran, not the polling loop."
        )
        # get_all_records() returns tag + output columns only (not input data).
        # Verify both batches by checking the tag (id) and output (doubled) columns.
        ids = sorted(records.column("id").to_pylist())
        assert ids == [1, 2]
        doubled = sorted(records.column("doubled").to_pylist())
        assert doubled == [20, 40]

    @pytest.mark.asyncio
    async def test_unbound_source_job_node_async_iter_raises(self):
        """Unbound SourceJobNode.async_iter_data() raises UnboundSourceError."""
        node = SourceJobNode(
            name="unbound",
            tag_schema=Schema({"id": int}),
            data_schema=Schema({"val": int}),
            bound_source=None,
        )

        with pytest.raises(UnboundSourceError):
            async for _ in node.async_iter_data():
                pass
