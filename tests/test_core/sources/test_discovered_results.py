"""Discover function pod results without the job that wrote them."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from types import ModuleType
from typing import Literal, Protocol
from unittest.mock import patch

import pyarrow as pa
import pytest

from orcapod import PipelineJob, discover_function_results, function_pod
from orcapod.contexts import get_default_context
from orcapod.contexts.stored import CURRENT_LAYOUTS
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    ExtensionAwareDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.write_lock import NoWriteLock
from orcapod.errors import (
    InputValidationError,
    ProvisionalHashWarning,
    TableListingNotSupportedError,
)
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.logical_types.user_class_identity import identity_record, identity_string
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ArrowTableSource, DerivedSource, DictSource
from orcapod.system_constants import constants
from orcapod.utils.provisional import reset_provisional_use_warnings
from tests.test_databases import fake_spiral_sdk


# The approved surrogate pipeline name changes only identity and ID-bearing values.
EXPECTED_DIFFERENCES = {
    "source_id",
    "content_hash",
    "system_tag_source_id",
    "source_info_tokens",
}


def _discover(database: ArrowDatabaseProtocol) -> list[tuple[str, DerivedSource]]:
    """List the discovery labels and open their stored sources."""
    return [
        (entry.function_name, entry.stored_source())
        for entry in discover_function_results(database)
    ]


def _open_discovered(
    database: ArrowDatabaseProtocol,
    node: FunctionJobNode,
    *,
    pipeline_name: str | None = None,
) -> DerivedSource:
    """Select and open the stored content for this reference node."""
    (entry,) = (
        entry
        for entry in discover_function_results(database)
        if entry.node_content_hash == node.content_hash()
    )
    assert entry.function_name == "summarize"
    assert entry.function_major == 0
    assert entry.function_type == "python.function.v1"
    assert entry.pipeline_record_count > 0
    source = entry.stored_source(pipeline_name=pipeline_name)
    assert entry.arrow_schemas == source.arrow_schemas
    return source


_TAGS = ("unit", "trial")
_OUTPUTS = ("artifact", "ratio")
_ROW_ID = "__rid"
_CALLS: list[tuple[int, int]] = []


@function_pod(output_keys=_OUTPUTS)
def summarize(x: int, y: int) -> tuple[Path, float | None]:
    """Return both a logical value and a nullable value."""
    _CALLS.append((x, y))
    return Path("artifacts") / f"{x + y}.txt", x / y if y else None


@pytest.fixture(autouse=True)
def _fresh_warnings_and_calls() -> Iterator[None]:
    """Reset the process-wide warning deduplication and the call log."""
    reset_provisional_use_warnings()
    _CALLS.clear()
    yield
    reset_provisional_use_warnings()
    _CALLS.clear()


class _OpenDatabase(Protocol):
    def __call__(self, name: str = "results") -> ArrowDatabaseProtocol: ...


@pytest.fixture(params=["memory", "delta", "spiral"])
def open_database(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[_OpenDatabase]:
    """Open a fresh reader on the same store after each run."""
    if request.param == "memory":
        databases: dict[str, InMemoryArrowDatabase] = {}

        def memory(name: str = "results") -> InMemoryArrowDatabase:
            if name not in databases:
                databases[name] = InMemoryArrowDatabase()
            return databases[name]

        yield memory
    elif request.param == "delta":
        yield lambda name="results": DeltaTableDatabase(tmp_path / name)
    else:
        with fake_spiral_sdk.install(tmp_path):
            yield lambda name="results": ConnectorArrowDatabase(
                SpiralDBKeyedConnector("p", name, writable=True)
            )


def _input(
    name: str,
    start: int,
    *,
    size: int = 2,
    interleaved: bool = False,
    data_tags: bool = False,
) -> ArrowTableSource:
    """Construct keyed, deliberately unsorted input with two tags and two values."""
    schema = pa.schema(
        [
            pa.field("unit", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.table(
        {
            "unit": [name] * size,
            "trial": list(range(size, 0, -1)),
            "x": [start + i for i in range(size, 0, -1)],
            "y": [i % 2 for i in range(size, 0, -1)],
        },
        schema=schema,
    )
    if interleaved:
        table = table.select(["y", "trial", "x", "unit"])
    return ArrowTableSource(
        table,
        tag_columns=_TAGS[::-1] if interleaved else _TAGS,
        tag_only_columns=not data_tags,
        record_id_columns=_TAGS,
        source_id=name,
    )


def _job(
    database: ArrowDatabaseProtocol,
    *sources: ArrowTableSource,
    name: str | tuple[str, ...] = ("examples", "summaries"),
    result_database: ArrowDatabaseProtocol | None = None,
) -> tuple[PipelineJob, tuple[FunctionJobNode, ...]]:
    """Attach the same pod to each input in one job."""
    job = PipelineJob(name=name, database=database, result_database=result_database)
    labels = [f"summary_{index}" for index in range(len(sources))]
    with job:
        for label, source in zip(labels, sources, strict=True):
            _ = summarize.pod(source, label=label)
    nodes: list[FunctionJobNode] = []
    for label in labels:
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        nodes.append(node)
    return job, tuple(nodes)


def _run(job: PipelineJob, asynchronous: bool) -> None:
    """Exercise the job's synchronous or asynchronous entry point."""
    if asynchronous:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()


def _stored_tables(database: ArrowDatabaseProtocol) -> dict[tuple[str, ...], pa.Table]:
    """Snapshot all stored paths, schemas and records including the storage key."""
    tables: dict[tuple[str, ...], pa.Table] = {}
    for path in database.list_table_paths():
        records = database.get_all_records(path, record_id_column=_ROW_ID)
        assert records is not None, path
        tables[path] = records.sort_by([(_ROW_ID, "ascending")])
    return tables


def _assert_unchanged(
    before: dict[tuple[str, ...], pa.Table], database: ArrowDatabaseProtocol
) -> None:
    """Check that opening and reading sources leaves every stored table unchanged."""
    after = _stored_tables(database)
    assert after.keys() == before.keys()
    for path, records in before.items():
        assert after[path].equals(records, check_metadata=True), path


def _assert_equivalent(
    actual: DerivedSource,
    node: FunctionJobNode,
    *,
    rows: int,
    expected_differences: frozenset[str] = frozenset(),
    stored_column_order: bool = False,
    data_tags: bool = False,
) -> None:
    """Compare with the default source and verify every value under the new name."""
    expected = node.stored_source()
    _, _, source_name = actual.source_id.partition(":")
    renamed = node.stored_source(source_id=source_name)
    assert actual.source_id == renamed.source_id
    assert actual.content_hash() == renamed.content_hash()
    assert actual.pipeline_hash() == renamed.pipeline_hash() == expected.pipeline_hash()
    for stored, declared in zip(
        actual.arrow_schemas, expected.arrow_schemas, strict=True
    ):
        if not stored_column_order:
            assert stored.names == declared.names
        assert set(stored.names) == set(declared.names)
        for name in stored.names:
            assert stored.field(name).equals(declared.field(name), check_metadata=True)
    differences: set[str] = set()
    if actual.source_id != expected.source_id:
        differences.add("source_id")
    if actual.content_hash() != expected.content_hash():
        differences.add("content_hash")

    data_columns = set(_OUTPUTS) | (set(_TAGS) if data_tags else set())
    for source in (expected, renamed, actual):
        tags, data = source.keys()
        assert set(tags) == set(_TAGS)
        assert set(data) == data_columns
    assert actual.output_schema() == renamed.output_schema() == expected.output_schema()

    system_tags, _ = expected.keys(columns={"system_tags": True})
    assert set(system_tags) - set(_TAGS)
    actual_system_tags, _ = actual.keys(columns={"system_tags": True})
    if stored_column_order:
        assert tuple(name for name in actual_system_tags if name not in _TAGS) == tuple(
            name for name in system_tags if name not in _TAGS
        )
    else:
        assert actual_system_tags == system_tags

    sort_keys: list[tuple[str, Literal["ascending", "descending"]]] = [
        (name, "ascending") for name in _TAGS
    ]
    for columns in ({}, {"all_info": True}):
        reference = expected.as_table(columns=columns).sort_by(sort_keys)
        renamed_table = renamed.as_table(columns=columns).sort_by(sort_keys)
        found = actual.as_table(columns=columns).sort_by(sort_keys)
        if stored_column_order:
            assert set(found.column_names) == set(reference.column_names)
            assert set(found.column_names) == set(renamed_table.column_names)
            reference = reference.select(found.column_names)
            renamed_table = renamed_table.select(found.column_names)
        assert found.schema.equals(reference.schema, check_metadata=True)
        assert found.equals(renamed_table, check_metadata=True)
        assert found.num_rows == reference.num_rows == rows
        assert reference.schema.field("ratio").nullable
        assert reference["ratio"].null_count == 1
        assert isinstance(reference.schema.field("artifact").type, pa.BaseExtensionType)
        for name in reference.column_names:
            if not found[name].equals(reference[name]):
                if name.startswith("_tag_source_id::"):
                    differences.add("system_tag_source_id")
                elif name in {f"_source_{key}" for key in data_columns}:
                    differences.add("source_info_tokens")
                else:
                    differences.add(name)
    assert differences == expected_differences


def test_surrogate_pipeline_name_changes_only_source_identity_and_provenance() -> None:
    """An explicit surrogate changes the derived ID and its generated provenance."""
    database = InMemoryArrowDatabase()
    job, (node,) = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    _assert_equivalent(
        _open_discovered(database, node, pipeline_name="surrogate"),
        node,
        rows=2,
        expected_differences=frozenset(EXPECTED_DIFFERENCES),
    )


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("interleaved", [False, True], ids=["grouped", "interleaved"])
def test_discovered_sources_match_two_nodes_in_one_pipeline_table(
    open_database: Callable[[], ArrowDatabaseProtocol],
    asynchronous: bool,
    interleaved: bool,
) -> None:
    """A shared physical pipeline table has separate stored content for each node."""
    job, nodes = _job(
        open_database(),
        _input("alpha", 10, interleaved=interleaved),
        _input("beta", 20, interleaved=interleaved),
    )
    _run(job, asynchronous)
    reader = open_database()
    before = _stored_tables(reader)
    (pipeline,) = [table for path, table in before.items() if path[-1] == "pdb_v2"]
    assert pipeline.num_rows == 4
    assert set(pipeline["__node_content_hash"].to_pylist()) == {
        node.content_hash().to_prefixed_digest() for node in nodes
    }

    calls = list(_CALLS)
    assert len(calls) == 4
    with pytest.warns(ProvisionalHashWarning):
        listing = _discover(reader)
        opened = [_open_discovered(reader, node) for node in nodes]

    expected_ids = {source.source_id for source in opened}
    assert len(expected_ids) == len(listing) == 2
    assert all(label for label, _ in listing)
    assert {source.source_id for _, source in listing} == expected_ids
    listed_by_id = {source.source_id: source for _, source in listing}
    for node, source in zip(nodes, opened, strict=True):
        _assert_equivalent(source, node, rows=2)
        _assert_equivalent(listed_by_id[source.source_id], node, rows=2)
    assert _CALLS == calls
    _assert_unchanged(before, open_database())


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_discovery_reads_rows_added_by_a_rerun(
    open_database: Callable[[], ArrowDatabaseProtocol], asynchronous: bool
) -> None:
    """A later run of the same content adds a new input instance."""
    job, (node,) = _job(open_database(), _input("alpha", 10))
    _run(job, asynchronous)
    reader = open_database()
    first = _open_discovered(reader, node)
    assert first.as_table().num_rows == 2

    # Bind a new snapshot of the same keyed source, retaining both original rows.
    job.bind({"alpha": _input("alpha", 10, size=3)})
    _run(job, asynchronous)
    after = _open_discovered(reader, node)
    assert after.source_id == first.source_id
    _assert_equivalent(after, node, rows=3)
    assert len(_CALLS) == 3


def test_discovery_keeps_the_stored_order_when_a_later_job_reorders_tags() -> None:
    """A reused pipeline keeps its first stored order despite a reordered declaration."""
    database = InMemoryArrowDatabase()
    job, (first,) = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    later, (reference,) = _job(database, _input("alpha", 10, interleaved=True))
    _run(later, asynchronous=False)
    source = _open_discovered(database, reference)

    assert source.arrow_schemas[0].names == list(_TAGS)
    assert reference.stored_source().arrow_schemas[0].names == list(reversed(_TAGS))
    assert first.content_hash() == reference.content_hash()
    assert len(_CALLS) == 2
    _assert_equivalent(source, reference, rows=2, stored_column_order=True)


@pytest.mark.parametrize("name", ["daily", "side_effect_function"])
def test_discovery_recovers_pipeline_folder_relative_to_its_view(
    open_database: Callable[[], ArrowDatabaseProtocol], name: str
) -> None:
    """An ordinary job name is relative even when it resembles a layout marker."""
    database = open_database()
    job, (node,) = _job(database.at("shared"), _input("alpha", 10), name=name)
    _run(job, asynchronous=False)
    (root_entry,) = discover_function_results(database)
    converter = get_default_context().type_converter
    assert isinstance(converter, TypeConverterProtocol)
    scoped_view = ExtensionAwareDatabase(database, converter=converter).at("shared")
    (scoped_entry,) = discover_function_results(scoped_view)

    assert root_entry.pipeline_name == ("shared", name)
    assert scoped_entry.pipeline_name == (name,)
    assert node.job_name == (name,)
    _assert_equivalent(scoped_entry.stored_source(), node, rows=2)
    _assert_equivalent(
        root_entry.stored_source(),
        node,
        rows=2,
        expected_differences=frozenset(EXPECTED_DIFFERENCES),
    )


def test_unnamed_pipeline_is_listed_and_requires_a_surrogate_to_open(
    open_database: _OpenDatabase,
) -> None:
    """An empty job name leaves the entry available under an explicit source name."""
    job, _ = _job(open_database(), _input("alpha", 10), name=())
    _run(job, asynchronous=False)

    (entry,) = discover_function_results(open_database())
    assert entry.pipeline_name is None
    with pytest.raises(ValueError, match="unnamed.*pipeline_name="):
        entry.stored_source()
    assert entry.stored_source(pipeline_name="from-root").as_table().num_rows == 2


def test_discovery_reads_a_separately_scoped_result_view_under_the_root() -> None:
    """The pipeline folder supplies the name when results live in a shared view."""
    database = InMemoryArrowDatabase()
    results = database.at("shared_results")
    job, (node,) = _job(database, _input("alpha", 10), result_database=results)
    _run(job, asynchronous=False)

    (entry,) = discover_function_results(database)
    assert entry.pipeline_name == job.name
    assert discover_function_results(results) == ()
    _assert_equivalent(entry.stored_source(), node, rows=2)


def test_named_discovery_can_open_a_job_with_a_separate_result_database(
    open_database: _OpenDatabase,
) -> None:
    """A separate result database is supplied the same way as for a job."""
    job, (node,) = _job(
        open_database(), _input("alpha", 10), result_database=open_database("outputs")
    )
    _run(job, asynchronous=False)

    assert discover_function_results(open_database()) == ()
    (entry,) = discover_function_results(
        open_database(), result_database=open_database("outputs")
    )
    assert entry.pipeline_name == job.name
    _assert_equivalent(entry.stored_source(), node, rows=2)


def test_discovery_ignores_an_unsupported_result_in_the_pipeline_view() -> None:
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job, (node,) = _job(database, _input("alpha", 10), result_database=results)
    _run(job, asynchronous=False)
    ((path, table),) = _stored_tables(results).items()
    unsupported_path = (*path[:-3], "unknown.function.v1", *path[-2:])
    database.add_records(unsupported_path, table, record_id_column=_ROW_ID, flush=True)

    for shared_view in (None, database):
        with pytest.raises(ValueError, match="Unknown data function type"):
            discover_function_results(database, result_database=shared_view)

    (entry,) = discover_function_results(database, result_database=results)
    _assert_equivalent(entry.stored_source(), node, rows=2)


def test_discovery_ignores_a_malformed_pipeline_in_the_result_view() -> None:
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job, (node,) = _job(database, _input("alpha", 10), result_database=results)
    _run(job, asynchronous=False)
    ((path, table),) = _stored_tables(database).items()
    malformed_path = (*path[:-2], "schema:f", path[-1])
    results.add_records(malformed_path, table, record_id_column=_ROW_ID, flush=True)

    for shared_view in (None, results):
        with pytest.raises(
            InputValidationError, match="Malformed function pipeline path"
        ):
            discover_function_results(results, result_database=shared_view)

    (entry,) = discover_function_results(database, result_database=results)
    _assert_equivalent(entry.stored_source(), node, rows=2)


def test_discovery_preserves_exact_job_and_function_paths(
    open_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    """Punctuation and repeated underscores survive every discovery backend."""
    job_name = ("samples-west.v2__stored", "daily-run.v1__raw")
    function_name = "summary-step.v3__values"

    @function_pod(output_keys=_OUTPUTS, function_name=function_name)
    def calculate(x: int, y: int) -> tuple[Path, float | None]:
        return Path("artifacts") / f"{x}.txt", x / y if y else None

    job = PipelineJob(name=job_name, database=open_database())
    with job:
        _ = calculate.pod(_input("alpha", 10), label="calculate")
    _run(job, asynchronous=False)
    node = job.nodes["calculate"]
    assert isinstance(node, FunctionJobNode)
    (entry,) = discover_function_results(open_database())
    assert entry.pipeline_name == job_name
    assert entry.function_name == function_name
    assert entry.pipeline_path == (*job_name, *node.node_identity_path, "pdb_v2")
    assert entry.result_path == (*job_name, "_result", *node.node_uri, "rev1", "rdb_v1")
    _assert_equivalent(entry.stored_source(), node, rows=2)


@pytest.mark.parametrize("writable", [True, False], ids=["writable", "plain"])
def test_spiral_discovery_and_source_reads_do_not_write(
    tmp_path: Path, writable: bool
) -> None:
    """Read stored results or refuse plain mode without attempting any write."""
    with fake_spiral_sdk.install(tmp_path):
        writer = SpiralDBKeyedConnector("p", "results", writable=True)
        job, _ = _job(ConnectorArrowDatabase(writer), _input("reader", 10))
        _run(job, asynchronous=False)
        writer.close()

        mutators = (
            (fake_spiral_sdk.FakeProject, "create_keyed_table"),
            (fake_spiral_sdk.FakeKeyedTable, "set_metadata"),
            (fake_spiral_sdk.FakeKeyedTable, "append"),
            (fake_spiral_sdk.FakeKeyedTable, "writer"),
            (fake_spiral_sdk.FakeWriter, "append"),
            (fake_spiral_sdk.FakeWriter, "finish"),
            (fake_spiral_sdk.FakeWriter, "abort"),
            (NoWriteLock, "acquire"),
        )
        with ExitStack() as spies:
            calls = {
                f"{owner.__name__}.{method}": spies.enter_context(
                    patch.object(
                        owner, method, autospec=True, side_effect=getattr(owner, method)
                    )
                )
                for owner, method in mutators
            }
            database = ConnectorArrowDatabase(
                SpiralDBKeyedConnector("p", "results", writable=writable)
            )
            if writable:
                (entry,) = discover_function_results(database)
                assert entry.pipeline_record_count == 2
                source = entry.stored_source()
                assert source.head(1).table.num_rows == 1
                table = source.as_table().sort_by([("trial", "ascending")])
                assert table["trial"].to_pylist() == [1, 2]
                assert table["ratio"].null_count == 1
                assert len(list(entry.stored_source().iter_data())) == 2
                assert not source.check_for_new_data()
            else:
                with pytest.raises(
                    TableListingNotSupportedError, match="exact stored table paths"
                ):
                    discover_function_results(database)
            assert {
                name: spy.call_count for name, spy in calls.items() if spy.called
            } == {}


@pytest.mark.parametrize("backend", ["memory", "delta", "spiral"])
def test_discovery_recovers_an_ordinary_pipeline_without_its_function_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str
) -> None:
    if backend == "memory":
        database = InMemoryArrowDatabase()
        assert_discovery_without_function_module(
            lambda: database, ("memory", str(tmp_path)), tmp_path, monkeypatch
        )
    elif backend == "delta":
        path = tmp_path / "results"
        assert_discovery_without_function_module(
            lambda: DeltaTableDatabase(path),
            ("delta", str(path)),
            tmp_path,
            monkeypatch,
        )
    else:
        with fake_spiral_sdk.install(tmp_path):
            assert_discovery_without_function_module(
                lambda: ConnectorArrowDatabase(
                    SpiralDBKeyedConnector("p", "results", writable=True)
                ),
                ("spiral-fake", str(tmp_path), "p", "results"),
                tmp_path,
                monkeypatch,
            )


@contextmanager
def reopen_discovery_database(
    backend: str, *options: str
) -> Iterator[ArrowDatabaseProtocol]:
    """Open a reader in the subprocess, replaying Arrow IPC for in-memory storage."""
    if backend == "memory":
        (folder,) = options
        database = InMemoryArrowDatabase()
        path = Path(folder)
        for index, table_path in enumerate(
            json.loads((path / "tables.json").read_text())
        ):
            with (
                (path / f"table-{index}.arrow").open("rb") as raw,
                pa.ipc.open_file(raw) as stored,
            ):
                database.add_records(
                    tuple(table_path),
                    stored.read_all(),
                    record_id_column=_ROW_ID,
                    flush=True,
                )
        yield database
    elif backend == "delta":
        (directory,) = options
        yield DeltaTableDatabase(directory, create_base_path=False)
    else:
        fake_root, project, dataset, *prefix = options
        with (
            fake_spiral_sdk.install(fake_root)
            if backend == "spiral-fake"
            else nullcontext()
        ):
            url = os.environ.get("SPIRAL_SERVER_URL")
            overrides = (
                {"server.url": url} if url and backend == "spiral-live" else None
            )
            with SpiralDBKeyedConnector(
                project, dataset, overrides, writable=True
            ) as connector:
                yield ConnectorArrowDatabase(connector).at(*prefix)


def assert_discovery_without_function_module(
    open_database: Callable[[], ArrowDatabaseProtocol],
    child_database: tuple[str, ...],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    job_name: str | tuple[str, ...] = "measurements",
    expect_all_calls: bool = True,
) -> None:
    """Recover each function result, including in a process without the pod module."""
    module_file = tmp_path / f"discovery_example_pods_{uuid.uuid4().hex}.py"
    module_file.write_text(
        """\
from orcapod import function_pod

calls = []

@function_pod(output_keys=["scaled", "offset"], function_name="normalize-step.v1__values")
def normalize(x: int, y: int) -> tuple[int, int]:
    calls.append("normalize")
    return x * 2, y + 1

@function_pod(output_keys=["total", "difference"])
def combine(scaled: int, offset: int) -> tuple[int, int]:
    calls.append("combine")
    return scaled + offset, scaled - offset

@function_pod(output_keys=["area", "perimeter"])
def measure(x: int, y: int) -> tuple[int, int]:
    calls.append("measure")
    return x * y, 2 * (x + y)
""",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    pods = importlib.import_module(module_file.stem)
    database = open_database()
    first = DictSource(
        [
            {"unit": "north", "trial": 2, "x": 3, "y": 5, "unused": 100},
            {"unit": "north", "trial": 1, "x": 2, "y": 4, "unused": 200},
        ],
        tag_columns=_TAGS,
        tag_only_columns=True,
        source_id="north",
    )
    second = DictSource(
        [
            {"unit": "south", "trial": 2, "x": 7, "y": 3},
            {"unit": "south", "trial": 1, "x": 4, "y": 2},
            {"unit": "other", "trial": 1, "x": 8, "y": 4},
        ],
        tag_columns=_TAGS,
        tag_only_columns=True,
        source_id="south",
    )
    job = PipelineJob(name=job_name, database=database)
    with job:
        normalized = pods.normalize.pod(first.select_data_columns(["x", "y"]))
        _ = pods.combine.pod(normalized)
        _ = pods.measure.pod(second.filter(unit="south"))
    _ = job.run()
    calls = tuple(pods.calls)
    if expect_all_calls:
        assert sorted(calls) == [
            "combine",
            "combine",
            "measure",
            "measure",
            "normalize",
            "normalize",
        ]

    function_nodes = {
        node.content_hash(): node
        for node in job.nodes.values()
        if isinstance(node, FunctionJobNode)
    }
    entries = discover_function_results(open_database())
    assert {entry.node_content_hash for entry in entries} == set(function_nodes)
    assert {entry.function_name for entry in entries} == {
        "normalize-step.v1__values",
        "combine",
        "measure",
    }
    sort_keys: list[tuple[str, Literal["ascending", "descending"]]] = [
        (key, "ascending") for key in _TAGS
    ]
    expected = {}
    for entry in entries:
        node = function_nodes[entry.node_content_hash]
        assert entry.pipeline_name == job.name
        assert entry.pipeline_path == (*job.name, *node.node_identity_path, "pdb_v2")
        assert entry.result_path == (
            *job.name,
            "_result",
            *node.node_uri,
            "rev1",
            "rdb_v1",
        )
        live = node.stored_source()
        opened = entry.stored_source()
        assert opened.source_id == live.source_id
        assert opened.content_hash() == live.content_hash()
        assert opened.pipeline_hash() == live.pipeline_hash()
        assert opened.keys(all_info=True) == live.keys(all_info=True)
        for stored, declared in zip(
            opened.arrow_schemas, live.arrow_schemas, strict=True
        ):
            assert stored.equals(declared, check_metadata=True)
        assert (
            opened.as_table()
            .sort_by(sort_keys)
            .equals(node.as_table().sort_by(sort_keys), check_metadata=True)
        )
        table = opened.as_table(all_info=True).sort_by(sort_keys)
        assert table.equals(
            live.as_table(all_info=True).sort_by(sort_keys), check_metadata=True
        )
        expected[entry.function_name] = {
            "source_id": opened.source_id,
            "content_hash": opened.content_hash().to_string(),
            "pipeline_hash": opened.pipeline_hash().to_string(),
            "rows": table.to_pylist(),
        }
    assert tuple(pods.calls) == calls

    if child_database[0] == "memory":
        tables = _stored_tables(database)
        (tmp_path / "tables.json").write_text(
            json.dumps(list(tables)), encoding="utf-8"
        )
        for index, table in enumerate(tables.values()):
            with pa.ipc.new_file(
                str(tmp_path / f"table-{index}.arrow"), table.schema
            ) as output:
                output.write_table(table)
    module_file.unlink()
    reader = """\
import importlib.util
import json
import sys

from orcapod import discover_function_results
from tests.test_core.sources.test_discovered_results import reopen_discovery_database

module_name, *options = sys.argv[1:]
assert importlib.util.find_spec(module_name) is None
found = {}
with reopen_discovery_database(*options) as database:
    for entry in discover_function_results(database):
        source = entry.stored_source()
        table = source.as_table(all_info=True).sort_by([("unit", "ascending"), ("trial", "ascending")])
        found[entry.function_name] = {
            "source_id": source.source_id,
            "content_hash": source.content_hash().to_string(),
            "pipeline_hash": source.pipeline_hash().to_string(),
            "rows": table.to_pylist(),
        }
assert module_name not in sys.modules
print(json.dumps(found))
"""
    root = Path(__file__).resolve().parents[3]
    python_path = [str(root / "src"), str(root)]
    if existing := os.environ.get("PYTHONPATH"):
        python_path.append(existing)
    result = subprocess.run(
        [
            "uv",
            "run",
            "--no-project",
            "--python",
            sys.executable,
            "python",
            "-c",
            reader,
            module_file.stem,
            *child_database,
        ],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(python_path)},
        check=False,
        capture_output=True,
        text=True,
        timeout=120 if child_database[0] == "spiral-live" else 45,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == expected
    assert tuple(pods.calls) == calls


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_discovered_results_preserve_fall_through_data_tags(
    open_database: Callable[[], ArrowDatabaseProtocol], asynchronous: bool
) -> None:
    """Data-tags retain both roles and the same generated provenance."""
    job, (node,) = _job(open_database(), _input("alpha", 10, data_tags=True))
    _run(job, asynchronous)
    actual = _open_discovered(open_database(), node)
    _assert_equivalent(actual, node, rows=2, data_tags=True)


def test_pending_pipeline_and_result_rows_are_not_discoverable(
    open_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    """A database read may see its pending batch, while discovery sees only commits."""
    written = InMemoryArrowDatabase()
    job, _ = _job(written, _input("alpha", 10))
    _run(job, asynchronous=False)
    pending = open_database()
    for path, table in _stored_tables(written).items():
        pending.add_records(path, table, record_id_column=_ROW_ID)
        assert pending.get_all_records(path) is not None
    assert discover_function_results(pending) == ()


def test_opened_discovery_source_ignores_rows_queued_after_listing() -> None:
    """Queued rows on already committed paths do not leak into an opened source."""
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    (entry,) = discover_function_results(database)
    other = InMemoryArrowDatabase()
    larger, _ = _job(other, _input("alpha", 10, size=3))
    _run(larger, asynchronous=False)
    for path, table in _stored_tables(other).items():
        database.add_records(
            path, table, record_id_column=_ROW_ID, skip_duplicates=True
        )
    assert entry.stored_source().as_table().num_rows == 2
    database.flush()
    assert entry.stored_source().as_table().num_rows == 3


def test_discovered_source_keeps_its_first_read_until_rediscovery() -> None:
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    (entry,) = discover_function_results(database)
    source = entry.stored_source()
    assert source.as_table().num_rows == 2

    job.bind({"alpha": _input("alpha", 10, size=3)})
    _run(job, asynchronous=False)

    assert not source.check_for_new_data()
    assert source.as_table().num_rows == 2
    (fresh,) = discover_function_results(database)
    assert fresh.stored_source().as_table().num_rows == 3


@pytest.mark.parametrize("own_rows", [False, True], ids=["other-node", "opened-node"])
def test_opened_discovery_validates_lineage_of_its_own_rows(
    monkeypatch: pytest.MonkeyPatch, own_rows: bool
) -> None:
    database = InMemoryArrowDatabase()
    job, (first, second) = _job(database, _input("alpha", 10), _input("beta", 20))
    _run(job, asynchronous=False)
    (entry,) = (
        entry
        for entry in discover_function_results(database)
        if entry.node_content_hash == first.content_hash()
    )
    read = database.get_committed_records
    invalid_hash = (first if own_rows else second).content_hash().to_prefixed_digest()

    def read_null_lineage(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        table = read(record_path, record_id_column)
        if table is None or record_path != entry.pipeline_path:
            return table
        (name,) = [
            column
            for column in table.column_names
            if column.startswith("_tag_record_id::")
        ]
        field = table.schema.field(name)
        hashes = table[constants.NODE_CONTENT_HASH_COL].to_pylist()
        # Put the invalid node's two rows last so selection moves row 2 to row 0.
        order = sorted(range(table.num_rows), key=lambda i: hashes[i] == invalid_hash)
        assert [hashes[i] == invalid_hash for i in order] == [False, False, True, True]
        table = table.take(order)
        values = table[name].to_pylist()
        values[2] = None
        return table.set_column(
            table.schema.get_field_index(name), field, pa.array(values, type=field.type)
        )

    monkeypatch.setattr(database, "get_committed_records", read_null_lineage)
    if own_rows:
        with pytest.raises(
            InputValidationError, match="null or non-text system-tag pair.*origin row 2"
        ):
            entry.stored_source().as_table()
    else:
        assert entry.stored_source().as_table().num_rows == 2


def test_discovery_rejects_an_odd_pipeline_digest_with_its_path() -> None:
    written = InMemoryArrowDatabase()
    job, _ = _job(written, _input("alpha", 10))
    _run(job, asynchronous=False)
    database = InMemoryArrowDatabase()
    for path, table in _stored_tables(written).items():
        if path[-1] == "pdb_v2":
            path = (*path[:-2], "schema:f", path[-1])
        database.add_records(path, table, record_id_column=_ROW_ID, flush=True)
    with pytest.raises(
        InputValidationError, match="Malformed function pipeline path.*schema:f.*pdb_v2"
    ):
        discover_function_results(database)


def test_discovery_retries_an_index_when_a_missing_result_commits(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    written, written_results = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    first, _ = _job(
        written, _input("alpha", 10), name="first", result_database=written_results
    )
    _run(first, asynchronous=False)
    ((result_path, first_results),) = _stored_tables(written_results).items()
    second, (second_node,) = _job(
        written, _input("beta", 20), name="second", result_database=written_results
    )
    _run(second, asynchronous=False)
    all_results = _stored_tables(written_results)[result_path]
    assert all_results.num_rows > first_results.num_rows

    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    results.add_records(
        result_path, first_results, record_id_column=_ROW_ID, flush=True
    )
    for path, table in _stored_tables(written).items():
        database.add_records(path, table, record_id_column=_ROW_ID, flush=True)
    read_pipeline = database.get_committed_records
    read_result = results.get_committed_records
    result_reads = 0

    def commit_before_second_pipeline_read(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        if record_path[0] == "second":
            assert result_reads == 1
            results.add_records(
                result_path,
                all_results,
                record_id_column=_ROW_ID,
                skip_duplicates=True,
                flush=True,
            )
        return read_pipeline(record_path, record_id_column)

    def count_result_reads(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        nonlocal result_reads
        result_reads += 1
        return read_result(record_path, record_id_column)

    with monkeypatch.context() as reads:
        reads.setattr(
            database, "get_committed_records", commit_before_second_pipeline_read
        )
        reads.setattr(results, "get_committed_records", count_result_reads)
        first_entry, second_entry = discover_function_results(
            database, result_database=results
        )
    assert result_reads == 2
    assert "Expected one" not in caplog.text
    assert first_entry.pipeline_name == ("first",)
    assert second_entry.node_content_hash == second_node.content_hash()
    assert second_entry.stored_source().as_table().num_rows == 2


def test_discovery_reads_a_missing_result_index_once_per_pipeline_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = InMemoryArrowDatabase()
    written_results = InMemoryArrowDatabase()
    for name, start in [("first", 10), ("second", 20)]:
        job, _ = _job(
            database,
            *(_input(f"{name}_{i}", start + i) for i in range(3)),
            name=name,
            result_database=written_results,
        )
        _run(job, asynchronous=False)
    ((result_path, all_results),) = _stored_tables(written_results).items()
    results = InMemoryArrowDatabase()
    results.add_records(
        result_path, all_results.slice(0, 1), record_id_column=_ROW_ID, flush=True
    )
    read_result = results.get_committed_records
    result_reads = []

    def count_result_reads(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        result_reads.append(record_path)
        return read_result(record_path, record_id_column)

    monkeypatch.setattr(results, "get_committed_records", count_result_reads)
    assert discover_function_results(database, result_database=results) == ()
    assert result_reads == [result_path, result_path]


@pytest.mark.parametrize(
    "complete_copy", [False, True], ids=["partial-copy", "complete-copy"]
)
def test_result_pairing_requires_a_unique_complete_match(
    complete_copy: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """A partial overlap cannot hide the real result table, but a complete copy can."""
    database = InMemoryArrowDatabase()
    job, (node,) = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    ((path, result),) = [
        (path, table)
        for path, table in _stored_tables(database).items()
        if path[-1] == "rdb_v1"
    ]
    database.add_records(
        ("separate", *path[-6:]),
        result if complete_copy else result.slice(0, 1),
        record_id_column=_ROW_ID,
        flush=True,
    )
    entries = discover_function_results(database)
    if complete_copy:
        assert entries == ()
        assert "Found 2 result tables containing every result ID" in caplog.text
    else:
        (entry,) = entries
        _assert_equivalent(entry.stored_source(), node, rows=2)


@pytest.mark.parametrize("missing", ["lineage", "computed", "result-context"])
def test_incomplete_tables_are_refused_during_discovery(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """The listed table and missing field are identified before any entry is offered."""
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    read = database.get_committed_records
    layout = "rdb_v1" if missing == "result-context" else "pdb_v2"
    column = {
        "lineage": "_tag_record_id::",
        "computed": "__computed",
        "result-context": "__data_context",
    }[missing]

    def read_incomplete(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        table = read(record_path, record_id_column)
        if table is None or record_path[-1] != layout:
            return table
        (found,) = [name for name in table.column_names if name.startswith(column)]
        return table.drop_columns([found])

    monkeypatch.setattr(database, "get_committed_records", read_incomplete)
    with pytest.raises(InputValidationError, match=rf"{layout}.*{column}"):
        discover_function_results(database)


def test_discovery_rejects_an_output_type_that_disagrees_with_the_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mismatched stored type cannot produce an apparently valid source identity."""
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    read = database.get_committed_records

    def read_wrong_output_type(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        table = read(record_path, record_id_column)
        if table is None or record_path[-1] != "rdb_v1":
            return table
        index = table.schema.get_field_index("ratio")
        return table.set_column(index, "ratio", pa.nulls(table.num_rows, pa.string()))

    monkeypatch.setattr(database, "get_committed_records", read_wrong_output_type)
    with pytest.raises(InputValidationError, match="stored output schema differs"):
        discover_function_results(database)


@pytest.mark.parametrize(
    "extension_aware", [False, True], ids=["raw", "extension-aware"]
)
def test_discovery_checks_output_digest_before_importing_stored_types(
    monkeypatch: pytest.MonkeyPatch, extension_aware: bool
) -> None:
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    read = database.get_committed_records
    module_name = "discovery_test_output_types"
    identity = identity_record(
        "dataclass", f"{module_name}.Example", [("value", "int")]
    )
    metadata = {
        b"ARROW:extension:name": identity_string(identity).encode(),
        b"ARROW:extension:metadata": json.dumps(
            {
                "category": "orcapod.dataclass",
                "value_hash": "stored",
                "identity": identity,
            }
        ).encode(),
    }

    def read_wrong_output_type(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        table = read(record_path, record_id_column)
        if table is None or record_path[-1] != "rdb_v1":
            return table
        field = pa.field("ratio", pa.struct([("value", pa.int64())]), metadata=metadata)
        return table.set_column(
            table.schema.get_field_index(field.name),
            field,
            pa.nulls(table.num_rows, field.type),
        )

    original_import = importlib.import_module

    def observe_import(name: str, package: str | None = None) -> ModuleType:
        assert name != module_name, "imported a type from a rejected output schema"
        return original_import(name, package)

    reader: ArrowDatabaseProtocol = database
    if extension_aware:
        converter = get_default_context().type_converter
        assert isinstance(converter, TypeConverterProtocol)
        reader = ExtensionAwareDatabase(database, converter=converter)
    monkeypatch.setattr(database, "get_committed_records", read_wrong_output_type)
    monkeypatch.setattr(importlib, "import_module", observe_import)
    with pytest.raises(InputValidationError, match="stored output schema differs"):
        discover_function_results(reader)


def _copy_stale_tables(
    source: ArrowDatabaseProtocol,
    target: ArrowDatabaseProtocol,
    *,
    old_layout: bool,
) -> None:
    """Copy stored records using an earlier layout or a foreign data context."""
    for path, rows in _stored_tables(source).items():
        if old_layout:
            if path[-1] == "rdb_v1":
                path = (*path[:-2], "rdb_v2")
            else:
                assert path[-1] == "pdb_v2"
                path = (*path[:-1], "pdb_v1")
            assert path[-1] not in CURRENT_LAYOUTS
            rows = rows.drop(["__data_context"])
        else:
            index = rows.schema.get_field_index("__data_context")
            field = rows.schema.field(index)
            contexts = pa.array(["std:v0.9:other"] * rows.num_rows, type=field.type)
            rows = rows.set_column(index, field, contexts)
        target.add_records(path, rows, record_id_column=_ROW_ID)
    target.flush()


@pytest.mark.parametrize(
    "old_layout", [False, True], ids=["other-context", "old-layout"]
)
def test_stale_records_are_not_offered_as_current(
    old_layout: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Only the current node is discoverable alongside stale function pod records."""
    written = InMemoryArrowDatabase()
    job, (historical, matching) = _job(
        written, _input("historical", 50), _input("current", 100, size=3)
    )
    _run(job, asynchronous=False)

    database = InMemoryArrowDatabase()
    _copy_stale_tables(written, database, old_layout=old_layout)
    stale = _stored_tables(database)
    assert len(stale) == 2
    assert _discover(database) == []
    assert (
        "older table layout" if old_layout else "another data context"
    ) in caplog.text
    _assert_unchanged(stale, database)

    job, (node,) = _job(database, _input("current", 10))
    _run(job, asynchronous=False)
    assert node.content_hash() == matching.content_hash()
    assert node.content_hash() != historical.content_hash()
    before = _stored_tables(database)
    ((_, source),) = _discover(database)
    _assert_equivalent(source, node, rows=2)
    _assert_unchanged(before, database)
