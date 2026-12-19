"""Open stored function and operator results without executing a saved job."""

from __future__ import annotations

import importlib
import inspect
import json
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.csv as pa_csv
import pytest

from orcapod import PipelineJob, SourceNode, SourceOnlyPipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
    SQLiteConnector,
)
from orcapod.errors import ProvisionalHashWarning, SpiralDBSignInError
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ArrowTableSource, CSVSource, DerivedSource
from orcapod.types import CacheMode, Schema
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
                SpiralDBKeyedConnector("local", "test", writable=True)
            )
        yield kind, database


def _source(*, name: str = "input", x: tuple[int, int] = (4, 6)) -> ArrowTableSource:
    return ArrowTableSource(
        pa.table(
            {"unit": ["a", "b"], "trial": [2, 1], "x": list(x), "y": [1, 2]},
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


def _table(source: StreamProtocol) -> pa.Table:
    return source.as_table(all_info=True).sort_by(
        [("unit", "ascending"), ("trial", "ascending")]
    )


def test_node_attribute_lookup_on_both_job_types(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="summary", database=database)
    with job:
        for label in ("summary", "run", "extra-summary", "_private_summary"):
            summarize.pod(_source(name=f"input-{label}"), label=label)
        _ = summarize.pod(_source(name="diagram", x=(9, 12)), label="second_summary")
    _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)
    view = PipelineJob.load(saved, database, read_only=True)

    for job_view in (job, view):
        summary = job_view.summary
        second_summary = job_view.second_summary
        assert summary is job_view.nodes["summary"]
        assert second_summary is job_view.nodes["second_summary"]
        assert isinstance(summary, (FunctionJobNode, DerivedSource))
        assert isinstance(second_summary, (FunctionJobNode, DerivedSource))
        assert summary.as_table().sort_by("unit")["total"].to_pylist() == [5, 8]
        assert second_summary.as_table().sort_by("unit")["total"].to_pylist() == [
            10,
            14,
        ]
        assert callable(job_view.run)
        assert job_view.run is not job_view.nodes["run"]
        assert getattr(job_view, "extra-summary") is job_view.nodes["extra-summary"]
        assert "_private_summary" in job_view.nodes
        with pytest.raises(AttributeError) as private:
            _ = job_view._private_summary
        assert private.value.args == ("_private_summary",)
        with pytest.raises(AttributeError) as unknown:
            _ = job_view.unknown
        assert str(unknown.value) == (
            f"{type(job_view).__name__!r} has no attribute 'unknown'. "
            f"Available node labels: {sorted(job_view.nodes)}. "
            "Use .nodes for exact-string lookup."
        )

    assert "input-summary" in view.unavailable
    with pytest.raises(AttributeError) as unavailable:
        _ = getattr(view, "input-summary")
    message = str(unavailable.value)
    assert "has no attribute 'input-summary'" in message
    assert "Use .nodes for exact-string lookup." in message
    assert ".unavailable['input-summary']" in message
    assert view.unavailable["input-summary"] not in message

    assert callable(view.diagram)
    with pytest.raises(KeyError, match=view.unavailable["diagram"]):
        _ = view.nodes["diagram"]


def test_node_attribute_lookup_uses_python_normalized_identifier(
    tmp_path: Path,
) -> None:
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="normalized_labels", database=database)
    with job:
        _ = summarize.pod(_source(name="ascii"), label="K")
        _ = summarize.pod(_source(name="unicode", x=(9, 12)), label="K")
    _ = job.run()
    saved = tmp_path / "job.json"
    job.save(saved)
    view = PipelineJob.load(saved, database, read_only=True)

    for job_view in (job, view):
        assert job_view.K is job_view.nodes["K"]
        assert job_view.nodes["K"] is not job_view.nodes["K"]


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
            operator_factory = load_only.enter_context(
                patch("orcapod.pipeline.serialization.resolve_operator_from_config")
            )
            view = PipelineJob.load(
                saved,
                override_database,
                result_database=result_database,
                read_only=True,
            )
            operator_factory.assert_not_called()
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
        expected = _table(job.nodes[label].stored_source())
        assert actual.num_rows == expected.num_rows > 0
        assert actual.equals(expected, check_metadata=True)
        assert len(list(node_source.iter_data())) == expected.num_rows
        with pytest.raises(RuntimeError, match="source-only pipeline job cannot run"):
            _ = node_source.run()

    for label, reason in view.unavailable.items():
        assert label not in view.nodes
        with pytest.raises(KeyError) as exc:
            _ = view.nodes[label]
        if label == "input":
            assert exc.value.args == (
                f"Source slot {label!r} is unavailable: {reason}",
            )
        else:
            assert exc.value.args == (
                f"Node {label!r} has no stored results: {reason}",
            )
    with pytest.raises(KeyError) as exc:
        _ = view.nodes["unknown"]
    assert exc.value.args == ("unknown",)

    loaded = PipelineJob.load(saved, override_database, result_database=result_database)
    assert loaded.nodes["cached"].as_table().num_rows == 0
    assert _table(loaded.nodes["cached"].stored_source()).num_rows == 2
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
    expected = _table(job.nodes["summary"].stored_source())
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
assert 'the source file is missing' in view.unavailable.values()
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


def test_read_only_saved_file_reads_results_without_reopening_grown_csv(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "input.csv"
    _ = csv.write_text("unit,trial,x,y\na,1,4,2\n", encoding="utf-8")

    @function_pod(output_keys="total")
    def total(x: int | None, y: int | None) -> int:
        return (x or 0) + (y or 0)

    database = InMemoryArrowDatabase()
    job = PipelineJob("summary", database=database)
    with job:
        source = CSVSource(
            csv, tag_columns=("unit", "trial"), tag_only_columns=True, source_id="input"
        )
        _ = total.pod(source, label="summary")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)
    _ = csv.write_text("unit,trial,x,y\na,1,4,2\nb,2,40,20\n", encoding="utf-8")

    with patch.object(pa_csv, "read_csv", wraps=pa_csv.read_csv) as read_csv:
        view = PipelineJob.load(saved, database, read_only=True)
        assert "summary" in view.diagram().to_text()
        assert view.nodes["summary"].as_table()["total"].to_pylist() == [6]
        read_csv.assert_not_called()

        source_reader = view.nodes["input"]
        assert source_reader.as_table().sort_by("trial")["x"].to_pylist() == [4, 40]
        assert view.nodes["input"] is source_reader
        read_csv.assert_called_once()


def test_view_truth_opens_sources_only_until_a_reader_is_found(
    tmp_path: Path,
) -> None:
    """``if view.nodes:`` stops at the first available reader: with a stored
    result it opens no source, and without one it opens sources only until one
    opens; ``len`` and enumeration stay exact (CodeRabbit on PR 735)."""
    first = tmp_path / "first.csv"
    second = tmp_path / "second.csv"
    for path in (first, second):
        _ = path.write_text("unit,trial,x,y\na,1,4,2\n", encoding="utf-8")

    @function_pod(output_keys="total")
    def total(x: int | None, y: int | None) -> int:
        return (x or 0) + (y or 0)

    def sources() -> tuple[CSVSource, CSVSource]:
        return tuple(  # pyright: ignore[reportReturnType]
            CSVSource(
                path,
                tag_columns=("unit", "trial"),
                tag_only_columns=True,
                source_id=path.stem,
            )
            for path in (first, second)
        )

    database = InMemoryArrowDatabase()
    with_result = PipelineJob("with_result", database=database)
    with with_result:
        left, right = sources()
        _ = total.pod(left, label="summary")
        _ = right.select_data_columns(("x",), label="only_x")
    assert with_result.run().ok
    saved = tmp_path / "with_result.json"
    with_result.save(saved)
    sources_only = PipelineJob("sources_only")
    with sources_only:
        left, right = sources()
        _ = left.select_data_columns(("x",), label="left_x")
        _ = right.select_data_columns(("y",), label="right_y")
    plain = tmp_path / "sources_only.json"
    sources_only.save(plain)

    with patch.object(CSVSource, "from_config", wraps=CSVSource.from_config) as opened:
        view = PipelineJob.load(saved, database, read_only=True)
        opened.reset_mock()
        assert view.nodes
        opened.assert_not_called()

        view = PipelineJob.load(plain, read_only=True)
        opened.reset_mock()
        assert view.nodes
        assert opened.call_count == 1
        assert len(view.nodes) == 2
        assert sorted(view.nodes) == ["first", "second"]


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (
            ImportError,
            "the source implementation or a required dependency is unavailable",
        ),
        (SpiralDBSignInError, "the reader must sign in to SpiralDB"),
        (PermissionError, "the reader lacks access to the source"),
        (OSError, "the source could not be rebuilt from its saved configuration"),
    ],
)
def test_read_only_source_failure_reports_a_safe_reason(
    tmp_path: Path, error: type[Exception], reason: str
) -> None:
    csv = tmp_path / "input.csv"
    csv.write_text("unit,trial,x,y\na,1,4,2\n", encoding="utf-8")
    job = PipelineJob("summary")
    with job:
        source = CSVSource(
            csv, tag_columns="unit", tag_only_columns=True, source_id="input"
        )
        source.select_data_columns(("x", "y"), label="values")
    saved = tmp_path / "job.json"
    job.save(saved)

    with patch.object(CSVSource, "from_config", side_effect=error(str(csv))):
        view = PipelineJob.load(saved, read_only=True)
        assert view.unavailable["input"] == reason
    assert "input" not in view.nodes
    with pytest.raises(KeyError) as exc:
        _ = view.nodes["input"]
    assert exc.value.args == (f"Source slot 'input' is unavailable: {reason}",)
    assert str(csv) not in repr(view.nodes)


def test_read_only_uses_source_graph_label_when_slot_name_matches_a_result(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "input.csv"
    csv.write_text("unit,trial,x,y\na,1,4,2\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    job = PipelineJob("summary", database=database)

    @function_pod(output_keys="total")
    def add(x: int | None, y: int | None) -> int:
        return (x or 0) + (y or 0)

    source = CSVSource(
        csv, tag_columns="unit", tag_only_columns=True, source_id="original"
    )
    with job:
        slot = SourceNode(
            name="values",
            label="input display",
            tag_schema=Schema({"unit": str | None}),
            data_schema=Schema({"trial": int | None, "x": int | None, "y": int | None}),
        )
        add.pod(slot, label="values")
    job.bind(sources={"values": source})
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)

    view = PipelineJob.load(saved, database, read_only=True)
    assert view.nodes["values"].as_table()["total"].to_pylist() == [6]
    assert view.nodes["input display"].as_table()["x"].to_pylist() == [4]


@pytest.mark.parametrize(
    "tag_order,order",
    [
        (("trial", "unit"), ("y", "trial", "x", "unit")),
        (("unit", "trial"), ("x", "unit", "y", "trial")),
    ],
)
@pytest.mark.parametrize("backend", ["memory", "delta"])
@pytest.mark.parametrize("plain_tags", [True, ("unit",), ("trial",), ()])
@pytest.mark.parametrize("async_path", [False, True])
@pytest.mark.asyncio
async def test_stored_sources_preserve_arrow_schemas(
    tmp_path: Path,
    backend: str,
    tag_order: tuple[str, ...],
    order: tuple[str, ...],
    plain_tags: bool | tuple[str, ...],
    async_path: bool,
) -> None:
    base = _source().as_table()
    fields = {
        "unit": pa.field(
            "unit", pa.large_string(), False, metadata={b"fixture": b"unit"}
        ),
        "trial": pa.field("trial", pa.int16(), False),
        "x": pa.field("x", pa.int32(), False, metadata={b"fixture": b"measure"}),
        "y": pa.field("y", pa.int8(), False),
    }
    schema = pa.schema(
        [fields[name] for name in order], metadata={b"fixture": b"schema"}
    )
    table = base.select(order).cast(schema)
    source = ArrowTableSource(
        table, tag_columns=tag_order, tag_only_columns=plain_tags, source_id="input"
    )
    db = (
        InMemoryArrowDatabase()
        if backend == "memory"
        else DeltaTableDatabase(tmp_path / "data")
    )
    job = PipelineJob("report", database=db)
    with job:
        data_tags = [name for name in source.keys()[1] if name in tag_order]
        source.select_data_columns(("y", *data_tags, "x"), label="cached")
        summarize.pod(source, label="summary")
    cached = job.nodes["cached"]
    cached.attach_databases(db.at(*job.name), cache_mode=CacheMode.LOG)
    result = await job.run_async() if async_path else job.run()
    assert result.ok
    saved = tmp_path / "job.json"
    job.save(saved)
    view = PipelineJob.load(saved, db, read_only=True)
    for label in ("cached", "summary"):
        actual = view.nodes[label]
        assert isinstance(actual, DerivedSource)
        expected = job.nodes[label].stored_source()
        with patch.object(
            type(db), "get_all_records", side_effect=AssertionError("fetched rows")
        ):
            assert actual.content_hash() == expected.content_hash(), label
            assert actual.pipeline_hash() == expected.pipeline_hash(), label
            for actual_schema, expected_schema in zip(
                actual.arrow_schemas, expected.arrow_schemas, strict=True
            ):
                assert actual_schema.equals(expected_schema, check_metadata=True), (
                    label,
                    actual_schema,
                    expected_schema,
                )
        assert actual.as_table(all_info=True).equals(
            expected.as_table(all_info=True), check_metadata=True
        ), label
        assert set(actual.keys()[0]) & set(actual.keys()[1]) == set(data_tags)


@pytest.mark.parametrize("backend", ["memory", "delta"])
def test_stored_operator_preserves_nested_field_metadata(
    tmp_path: Path, backend: str
) -> None:
    nested = pa.struct(
        [pa.field("inner", pa.int64(), nullable=False, metadata={b"unit": b"ms"})]
    )
    schema = pa.schema(
        [
            pa.field("key", pa.string(), nullable=False),
            pa.field("x", nested, nullable=False),
        ]
    )
    table = pa.Table.from_arrays(
        [pa.array(["a", "b"]), pa.array([{"inner": 1}, {"inner": 2}], type=nested)],
        schema=schema,
    )
    source = ArrowTableSource(
        table, tag_columns=["key"], tag_only_columns=True, source_id="input"
    )
    db = (
        InMemoryArrowDatabase()
        if backend == "memory"
        else DeltaTableDatabase(tmp_path / "cache")
    )
    job = PipelineJob("report", database=db)
    with job:
        source.select_data_columns(("x",), label="selection")
    original = job.nodes["selection"]
    original.attach_databases(db.at(*job.name), cache_mode=CacheMode.LOG)
    assert job.run().ok
    path = tmp_path / "job.json"
    job.save(path)
    stored = PipelineJob.load(path, db, read_only=True).nodes["selection"]
    assert isinstance(stored, DerivedSource)
    live = original.stored_source()
    assert stored.content_hash() == live.content_hash()
    assert stored.pipeline_hash() == live.pipeline_hash()
    with patch.object(
        type(db), "get_all_records", side_effect=AssertionError("fetched rows")
    ):
        for actual, expected in zip(
            stored.arrow_schemas, live.arrow_schemas, strict=True
        ):
            assert actual.equals(expected, check_metadata=True)
    assert stored.as_table().equals(live.as_table(), check_metadata=True)


def test_unbound_function_is_unavailable(tmp_path: Path) -> None:
    db = InMemoryArrowDatabase()
    job = PipelineJob("report", database=db)
    with job:
        slot = SourceNode(
            name="input",
            tag_schema=Schema({"unit": str, "trial": int}),
            data_schema=Schema({"x": int, "y": int}),
        )
        summarize.pod(slot, label="summary")
    saved = tmp_path / "job.json"
    job.save(saved)
    assert (
        json.loads(saved.read_text())["run"]["node_job_content_hashes"]["summary"]
        is None
    )
    view = PipelineJob.load(saved, db, read_only=True)
    assert view.unavailable["summary"] == "no run key was saved for the function"
    with pytest.raises(KeyError, match="Node 'summary' has no stored results"):
        _ = view.nodes["summary"]
    assert "summary" not in view.nodes


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", ["function", "operator"])
@pytest.mark.parametrize("async_path", [False, True])
async def test_stored_source_can_feed_another_job(
    tmp_path: Path, stored: str, async_path: bool
) -> None:
    db = InMemoryArrowDatabase()
    writer = PipelineJob("report", database=db)
    with writer:
        base = _source()
        if stored == "operator":
            base.select_data_columns(("x", "y"), label="stored")
        else:
            summarize.pod(base, label="stored")
    if stored == "operator":
        writer.nodes["stored"].attach_databases(
            db.at(*writer.name), cache_mode=CacheMode.LOG
        )
    result = await writer.run_async() if async_path else writer.run()
    assert result.ok
    saved = tmp_path / "job.json"
    writer.save(saved)
    source = PipelineJob.load(saved, db, read_only=True).nodes["stored"]
    assert isinstance(source, DerivedSource)
    columns = ("x", "y") if stored == "operator" else ("total", "difference")
    control = PipelineJob("control", database=db)
    original_source = writer.nodes["stored"].stored_source()
    with control:
        original_source.select_data_columns(columns, label="reuse")
    control_result = await control.run_async() if async_path else control.run()
    assert control_result.ok
    assert control.nodes["reuse"].as_table().num_rows == 2
    reader = PipelineJob("reader", database=db)
    with reader:
        source.select_data_columns(tuple(reversed(columns)), label="reuse")
    summary = await reader.run_async() if async_path else reader.run()
    assert summary.ok
    assert reader.nodes["reuse"].as_table().num_rows == 2

    assert source.content_hash() == original_source.content_hash()
    assert source.pipeline_hash() == original_source.pipeline_hash()
    assert (
        reader.nodes["reuse"]
        .as_table()
        .equals(control.nodes["reuse"].as_table(), check_metadata=True)
    )


def test_invalid_derived_job_path_is_unavailable(tmp_path: Path) -> None:
    db = InMemoryArrowDatabase()
    job_path = "example:report"
    job = PipelineJob(job_path, database=db)
    with job:
        summarize.pod(_source(), label="summary")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)

    assert "summary" in PipelineJob.load(saved, db).nodes
    view = PipelineJob.load(saved, db, read_only=True)
    assert set(view.labels) == {"input", "summary"}
    assert list(view.nodes) == []
    reason = view.unavailable["summary"]
    assert "separator of the default derived source id" in reason
    assert job_path in reason
    with pytest.raises(AttributeError) as unavailable:
        _ = view.summary
    message = str(unavailable.value)
    assert "Use .nodes for exact-string lookup." in message
    assert ".unavailable['summary']" in message
    assert job_path not in message


@pytest.mark.parametrize("stored", ["function", "operator"])
def test_view_sources_hide_live_origins(tmp_path: Path, stored: str) -> None:
    db = InMemoryArrowDatabase()
    job = PipelineJob("report", database=db)
    with job:
        base = _source()
        if stored == "operator":
            base.select_data_columns(("x", "y"), label="stored")
        else:
            summarize.pod(base, label="stored")
    node = job.nodes["stored"]
    if stored == "operator":
        node.attach_databases(db.at(*job.name), cache_mode=CacheMode.LOG)
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)

    assert node.stored_source().stored_result_origin is node
    view_source = PipelineJob.load(saved, db, read_only=True).nodes["stored"]
    assert isinstance(view_source, DerivedSource)
    assert view_source.stored_result_origin is None


@pytest.mark.parametrize("node_type", [FunctionJobNode, OperatorJobNode])
def test_stored_source_public_signature(
    node_type: type[FunctionJobNode | OperatorJobNode],
) -> None:
    parameters = inspect.signature(node_type.stored_source).parameters
    assert tuple(parameters) == ("self", "tags_as_data", "source_id")
    assert parameters["source_id"].kind is inspect.Parameter.KEYWORD_ONLY


def test_read_only_source_uses_latest_result_per_lineage(tmp_path: Path) -> None:
    db = InMemoryArrowDatabase()

    def run(changed_x: int) -> PipelineJob:
        job = PipelineJob("report", database=db)
        table = _source().as_table()
        x_field = table.schema.field("x")
        table = table.set_column(
            table.column_names.index("x"),
            x_field,
            pa.array([changed_x, 6], type=x_field.type),
        )
        source = ArrowTableSource(
            table,
            tag_columns=("unit", "trial"),
            tag_only_columns=True,
            record_id_columns=("unit", "trial"),
            source_id="input",
        )
        with job:
            summarize.pod(source, label="summary")
        assert job.run().ok
        return job

    first = run(4)
    second = run(9)
    original = second.nodes["summary"]
    assert first.nodes["summary"].content_hash() == original.content_hash()
    records = original.get_all_records(all_info=True)
    assert records is not None and records.num_rows == 3
    saved = tmp_path / "job.json"
    second.save(saved)

    source = PipelineJob.load(saved, db, read_only=True).nodes["summary"]
    assert _table(source).equals(_table(original.stored_source()), check_metadata=True)
    assert source.as_table().sort_by("unit").to_pylist() == [
        {"unit": "a", "trial": 2, "total": 10, "difference": 8},
        {"unit": "b", "trial": 1, "total": 8, "difference": 4},
    ]


def test_read_only_source_resolves_a_relative_path_from_the_load_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deferred reader opens a relative saved path from the directory the job
    was loaded in, never from a later working directory (CodeRabbit on PR 733)."""
    loaded_in = tmp_path / "loaded_in"
    elsewhere = tmp_path / "elsewhere"
    for directory, value in ((loaded_in, 4), (elsewhere, 99)):
        directory.mkdir()
        _ = (directory / "input.csv").write_text(
            f"unit,trial,x,y\na,1,{value},2\n", encoding="utf-8"
        )

    @function_pod(output_keys="total")
    def total(x: int | None, y: int | None) -> int:
        return (x or 0) + (y or 0)

    monkeypatch.chdir(loaded_in)
    database = InMemoryArrowDatabase()
    job = PipelineJob("summary", database=database)
    with job:
        source = CSVSource(
            "input.csv",
            tag_columns=("unit", "trial"),
            tag_only_columns=True,
            source_id="input",
        )
        _ = total.pod(source, label="summary")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)

    view = PipelineJob.load(saved, database, read_only=True)
    monkeypatch.chdir(elsewhere)
    assert view.nodes["input"].as_table()["x"].to_pylist() == [4]
