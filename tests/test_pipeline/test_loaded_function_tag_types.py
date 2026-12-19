"""Saved function nodes retain the Arrow types of their tags (ITL-1976)."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.sources import ArrowTableSource, DerivedSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator


@function_pod(output_keys=("double", "offset"))
def transform(value: int, weight: float) -> tuple[int, float]:
    """Transform both data columns while retaining the input tags."""
    return 2 * value, weight + 0.5


@pytest.fixture(params=["timestamp", "date"])
def saved_job(
    request: pytest.FixtureRequest,
    tmp_path: Path,
) -> tuple[PipelineJob, InMemoryArrowDatabase, Path, pa.Schema]:
    """Save a function after an operator with two tag and two data columns."""
    columns: dict[str, pa.Array[Any]] = {
        "unit": pa.array([1, 2], type=pa.uint32()),
        "x": pa.array([3, 5], type=pa.int64()),
        "w": pa.array([0.25, 0.5], type=pa.float64()),
    }
    if request.param == "timestamp":
        columns["session"] = pa.array(
            [datetime(2000, 1, 2), datetime(2000, 1, 3)], type=pa.timestamp("us")
        )
        tag_names = ["session", "unit"]
        layout = ["unit", "w", "session", "x"]
        mapping = {"x": "value", "w": "weight"}
    else:
        columns["day"] = pa.array([date(2000, 1, 2), None], type=pa.date32())
        tag_names = ["unit", "day"]
        layout = ["x", "day", "w", "unit"]
        mapping = {"w": "weight", "x": "value"}
    schema = pa.schema(
        pa.field(name, columns[name].type, nullable=name == "day") for name in layout
    )
    source = ArrowTableSource(
        pa.Table.from_arrays([columns[name] for name in layout], schema=schema),
        tag_columns=tag_names,
        tag_only_columns=True,
        source_id="typed_input",
    )
    database = InMemoryArrowDatabase()
    job = PipelineJob(name=("typed_tags",), database=database)
    with job:
        _ = transform.pod(source.map_data(mapping, label="mapped"), label="transformed")
    path = tmp_path / "job.json"
    return job, database, path, pa.schema([schema.field(name) for name in tag_names])


@pytest.mark.parametrize("loader", ["file", "repository"])
@pytest.mark.parametrize(
    "orchestrator_type", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_read_only_function_node_retains_saved_tag_types(
    saved_job: tuple[PipelineJob, InMemoryArrowDatabase, Path, pa.Schema],
    loader: str,
    orchestrator_type: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
) -> None:
    """A stored view reproduces the original derived source's schemas, rows and hashes."""
    job, database, path, tag_schema = saved_job
    _ = job.run(orchestrator=orchestrator_type())
    expected = job.nodes["transformed"].stored_source()
    if loader == "file":
        job.save(path)
        view = PipelineJob.load(path, database=database, read_only=True)
    else:
        repository = PipelineRepository(InMemoryArrowDatabase())
        _ = repository.publish(job)
        view = repository.load(job.name, database=database, read_only=True)
    actual = view.nodes["transformed"]
    assert isinstance(actual, DerivedSource)

    expected_table = expected.as_table(all_info=True).sort_by("unit")
    actual_table = actual.as_table(all_info=True).sort_by("unit")
    assert actual_table.equals(expected_table, check_metadata=True)
    assert actual.arrow_schemas == (tag_schema, expected.arrow_schemas[1])
    assert actual.content_hash() == expected.content_hash()
    assert actual.pipeline_hash() == expected.pipeline_hash()


@pytest.mark.parametrize(
    "orchestrator_type", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_load_only_function_node_retains_saved_tag_types(
    saved_job: tuple[PipelineJob, InMemoryArrowDatabase, Path, pa.Schema],
    orchestrator_type: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
) -> None:
    """The load-only run can also present the stored output as a source."""
    job, database, path, tag_schema = saved_job
    _ = job.run(orchestrator=orchestrator_type())
    job.save(path)
    loaded = PipelineJob.load(path, database=database)
    loaded.bind(sources=job.sources)
    _ = loaded.run(orchestrator=orchestrator_type(), load_only=True)

    expected_node = job.nodes["transformed"]
    actual_node = loaded.nodes["transformed"]
    expected = expected_node.stored_source()
    actual = actual_node.stored_source()
    assert actual.arrow_schemas == (tag_schema, expected.arrow_schemas[1])
    assert (
        actual.as_table(all_info=True)
        .sort_by("unit")
        .equals(expected.as_table(all_info=True).sort_by("unit"), check_metadata=True)
    )
    assert actual_node.content_hash() == expected_node.content_hash()
    assert actual_node.pipeline_hash() == expected_node.pipeline_hash()


def test_partial_function_schema_keeps_existing_fallback(
    saved_job: tuple[PipelineJob, InMemoryArrowDatabase, Path, pa.Schema],
) -> None:
    """A descriptor missing a schema role still uses the existing derivation."""
    job, database, path, _ = saved_job
    _ = job.run(orchestrator=AsyncPipelineOrchestrator())
    job.save(path)
    payload = json.loads(path.read_text())
    descriptor = next(
        node
        for node in payload["pipeline"]["nodes"].values()
        if node["label"] == "transformed"
    )
    del descriptor["output_schema"]["data"]
    _ = path.write_text(json.dumps(payload))

    loaded = PipelineJob.load(path, database=database)
    assert getattr(loaded.nodes["transformed"], "arrow_schemas", None) is None
    view = PipelineJob.load(path, database=database, read_only=True)
    source = view.nodes["transformed"]
    assert isinstance(source, DerivedSource)
    assert source.arrow_schemas[0].field("unit").type == pa.int64()
