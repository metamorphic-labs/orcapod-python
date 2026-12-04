"""Open stored function and operator results without executing a saved job."""

from __future__ import annotations

import importlib
import json
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pytest

from orcapod import PipelineJob, SourceOnlyPipelineJob, function_pod
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBConnector,
    SQLiteConnector,
)
from orcapod.errors import ProvisionalHashWarning
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ArrowTableSource, CSVSource, DerivedSource
from orcapod.types import CacheMode
from orcapod.utils.provisional import reset_provisional_use_warnings
from tests.test_databases import fake_spiral_sdk


@function_pod(output_keys=("total", "difference"))
def summarize(x: int, y: int) -> tuple[int, int]:
    """Return two values for every input row."""
    return x + y, x - y


@pytest.fixture(params=["memory", "delta", "spiral"])
def store(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[tuple[str, ArrowDatabaseProtocol]]:
    """Provide a real database or a connector using the fake SDK."""
    kind = request.param
    with ExitStack() as stack:
        if kind == "memory":
            database = InMemoryArrowDatabase()
        elif kind == "delta":
            database = DeltaTableDatabase(tmp_path / "data")
        else:
            _ = stack.enter_context(fake_spiral_sdk.install(tmp_path))
            database = ConnectorArrowDatabase(
                SpiralDBConnector("local", "test", writable=True)
            )
        yield kind, database


def _source(*, name: str = "input") -> ArrowTableSource:
    return ArrowTableSource(
        pa.table(
            {"unit": ["a", "b"], "trial": [2, 1], "x": [4, 6], "y": [1, 2]},
            schema=pa.schema(
                [
                    pa.field("unit", pa.large_string(), nullable=False),
                    pa.field("trial", pa.int64(), nullable=False),
                    pa.field("x", pa.int64(), nullable=False),
                    pa.field("y", pa.int64(), nullable=False),
                ]
            ),
        ),
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        record_id_columns=["unit", "trial"],
        source_id=name,
    )


def _table(source: DerivedSource) -> pa.Table:
    return source.as_table(all_info=True).sort_by(
        [("unit", "ascending"), ("trial", "ascending")]
    )


@pytest.mark.parametrize("cache_mode", [CacheMode.LOG, CacheMode.REPLAY])
def test_read_only_saved_nodes(
    store: tuple[str, ArrowDatabaseProtocol], tmp_path: Path, cache_mode: CacheMode
) -> None:
    kind, database = store
    name = "summary" if kind == "memory" else ("examples", "summary")
    result_database = InMemoryArrowDatabase() if kind == "memory" else None
    job = PipelineJob(name=name, database=database, result_database=result_database)
    with job:
        source = _source()
        source.select_data_columns(("x", "y"), label="cached")
        source.select_data_columns(("x",), label="uncached")
        summarize.pod(source, label="summary")
    cached = job.nodes["cached"]
    scope = database.at(*job.name)
    cached.attach_databases(pipeline_database=scope, cache_mode=CacheMode.LOG)
    _ = job.run()
    if cache_mode is CacheMode.REPLAY:
        cached.attach_databases(pipeline_database=scope, cache_mode=cache_mode)
        cached.clear_cache()
        _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)

    override_database = None if kind == "delta" else database
    with ExitStack() as read_only:
        for method in ("add_record", "add_records", "flush"):
            _ = read_only.enter_context(
                patch.object(type(database), method, side_effect=AssertionError(method))
            )
        with ExitStack() as load_only:
            for method in (
                "get_all_records",
                "get_records_by_ids",
                "get_records_with_column_value",
            ):
                _ = load_only.enter_context(
                    patch.object(
                        type(database), method, side_effect=AssertionError(method)
                    )
                )
            factories = [
                load_only.enter_context(
                    patch(f"orcapod.pipeline.serialization.{factory}")
                )
                for factory in (
                    "resolve_source_from_config",
                    "resolve_operator_from_config",
                )
            ]
            view = PipelineJob.load(
                saved,
                override_database,
                result_database=result_database,
                read_only=True,
            )
            for factory in factories:
                factory.assert_not_called()
        tables = {label: _table(source) for label, source in view.nodes.items()}

    assert isinstance(view, SourceOnlyPipelineJob)
    assert view.name == job.name
    document = json.loads(saved.read_text())
    assert view.labels == tuple(
        desc["label"] for desc in document["pipeline"]["nodes"].values()
    )
    assert set(view.unavailable) == {"input", "uncached"}
    assert set(view.nodes) == set(job.nodes) - set(view.unavailable)
    assert list(view.nodes.values()) == list(dict(view.nodes).values())
    for label, node_source in view.nodes.items():
        assert isinstance(node_source, DerivedSource)
        actual = tables[label]
        expected = _table(job.nodes[label].as_source())
        assert actual.num_rows == expected.num_rows > 0
        assert actual.equals(expected, check_metadata=True)
        assert len(list(node_source.iter_data())) == expected.num_rows
        with pytest.raises(RuntimeError, match="source-only pipeline job cannot run"):
            _ = node_source.run()

    for label, reason in view.unavailable.items():
        assert label not in view.nodes
        with pytest.raises(KeyError) as exc:
            _ = view.nodes[label]
        assert exc.value.args == (f"Node {label!r} has no stored results: {reason}",)
    with pytest.raises(KeyError) as exc:
        _ = view.nodes["unknown"]
    assert exc.value.args == ("unknown",)

    loaded = PipelineJob.load(saved, override_database, result_database=result_database)
    assert loaded.nodes["cached"].as_table().num_rows == 0
    assert _table(loaded.nodes["cached"].as_source()).num_rows == 2
    with pytest.raises(RuntimeError, match="source-only pipeline job cannot run"):
        view.run(load_only=True)


def test_read_only_shared_cache_without_matching_operator_rows(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    writer = PipelineJob(name="summary", database=database)
    with writer:
        _source(name="first").select_data_columns(("x", "y"), label="cached")
    writer.nodes["cached"].attach_databases(
        pipeline_database=database.at(*writer.name), cache_mode=CacheMode.LOG
    )
    _ = writer.run()

    other = PipelineJob(name="summary", database=database)
    with other:
        _source(name="second").select_data_columns(("x", "y"), label="cached")
    _ = other.run()
    saved = tmp_path / "job.json"
    other.save(saved)

    view = PipelineJob.load(saved, database, read_only=True)
    assert list(view.nodes) == ["cached"]
    with pytest.raises(RuntimeError, match="Node 'cached' has no stored results"):
        _ = view.nodes["cached"].as_table()


def test_read_only_sqlite_job_without_stored_outputs(tmp_path: Path) -> None:
    # SQLite cannot store the timestamp field in function and operator records.
    database = ConnectorArrowDatabase(SQLiteConnector(str(tmp_path / "data.db")))
    job = PipelineJob(name="summary", database=database)
    with job:
        _source().select_data_columns(("x", "y"), label="uncached")
    _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)

    view = PipelineJob.load(saved, database, read_only=True)
    assert set(view.labels) == {"input", "uncached"}
    assert dict(view.nodes) == {}
    assert set(view.unavailable) == set(view.labels)
    with pytest.raises(KeyError, match="Node 'uncached' has no stored results"):
        _ = view.nodes["uncached"]


@pytest.mark.asyncio
async def test_read_only_missing_rows_and_warning(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job = PipelineJob(name="summary", database=database, result_database=results)
    with job:
        summarize.pod(_source(), label="summary")
    _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)

    reset_provisional_use_warnings()
    try:
        with pytest.warns(
            ProvisionalHashWarning, match=r"PipelineJob.load\(read_only=True\)"
        ):
            missing_binding = PipelineJob.load(saved, database, read_only=True)
        assert "binding" in missing_binding.unavailable["summary"]
        missing_rows = PipelineJob.load(
            saved, database, result_database=InMemoryArrowDatabase(), read_only=True
        )
        source = missing_rows.nodes["summary"]
        for read in (source.as_table, source.head, lambda: list(source.iter_data())):
            with pytest.raises(
                RuntimeError, match="Node 'summary' has no stored results"
            ):
                _ = read()
        with pytest.raises(RuntimeError, match="source-only pipeline job cannot run"):
            await missing_rows.run_async(load_only=True)
    finally:
        reset_provisional_use_warnings()


def test_read_only_in_fresh_process_without_code_or_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module_path = tmp_path / "example_pod.py"
    module_path.write_text(
        "from orcapod import function_pod\n"
        "@function_pod(output_keys=('total', 'difference'))\n"
        "def summarize(x: int | None, y: int | None) -> tuple[int, int]:\n"
        "    return (x or 0) + (y or 0), (x or 0) - (y or 0)\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module("example_pod")

    csv_path = tmp_path / "input.csv"
    csv_path.write_text("unit,trial,x,y\nb,2,4,1\na,1,6,2\n")
    database = DeltaTableDatabase(tmp_path / "data")
    job = PipelineJob(name=("examples", "summary"), database=database)
    with job:
        module.summarize.pod(
            CSVSource(csv_path, tag_columns=["unit", "trial"], tag_only_columns=True),
            label="summary",
        )
    _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)
    expected = _table(job.nodes["summary"].as_source())
    reference = tmp_path / "expected.arrow"
    with pa.ipc.new_file(str(reference), expected.schema) as writer:
        writer.write_table(expected)

    module_path.unlink()
    csv_path.unlink()
    code = """
import importlib.util
import sys
import pyarrow as pa
from orcapod import PipelineJob

assert importlib.util.find_spec('example_pod') is None
view = PipelineJob.load(sys.argv[1], read_only=True)
actual = view.nodes['summary'].as_table(all_info=True).sort_by(
    [('unit', 'ascending'), ('trial', 'ascending')]
)
with pa.ipc.open_file(sys.argv[2]) as reader:
    assert actual.equals(reader.read_all(), check_metadata=True)
"""
    _ = subprocess.run(
        [sys.executable, "-c", code, str(saved), str(reference)],
        cwd=tmp_path,
        check=True,
        timeout=60,
    )
