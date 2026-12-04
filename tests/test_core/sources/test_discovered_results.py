"""Discover function pod results without the job that wrote them."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

from orcapod import PipelineJob, discover_function_results, function_pod
from orcapod.contexts.stored import CURRENT_LAYOUTS
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBConnector,
)
from orcapod.errors import InputValidationError, ProvisionalHashWarning
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ArrowTableSource, DerivedSource
from orcapod.utils.provisional import reset_provisional_use_warnings
from tests.test_databases import fake_spiral_sdk


# Pending developer approval. Pin every difference attributable to the source name.
EXPECTED_DIFFERENCES = {
    "source_id",
    "content_hash",
    "system_tag_source_id",
    "source_info_tokens",
}


def _discover(database: ArrowDatabaseProtocol) -> list[tuple[str, DerivedSource]]:
    """List the discovery labels and open their stored sources."""
    return [
        (entry.function_name, entry.as_source())
        for entry in discover_function_results(database)
    ]


def _open_discovered(
    database: ArrowDatabaseProtocol, node: FunctionJobNode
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
    source = entry.as_source()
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


@pytest.fixture(params=["memory", "delta", "spiral"])
def open_database(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[Callable[[], ArrowDatabaseProtocol]]:
    """Open a fresh reader on the same store after each run."""
    if request.param == "memory":
        database = InMemoryArrowDatabase()
        yield lambda: database
    elif request.param == "delta":
        yield lambda: DeltaTableDatabase(tmp_path / "results")
    else:
        with fake_spiral_sdk.install(tmp_path):
            yield lambda: ConnectorArrowDatabase(
                SpiralDBConnector("p", "d", writable=True)
            )


def _input(
    name: str, start: int, *, size: int = 2, interleaved: bool = False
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
        tag_only_columns=True,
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
) -> None:
    """Compare with the default source and verify every value under the new name."""
    expected = node.as_source()
    _, _, source_name = actual.source_id.partition(":")
    renamed = node.as_source(source_id=source_name)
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

    for source in (expected, renamed, actual):
        tags, data = source.keys()
        assert set(tags) == set(_TAGS)
        assert set(data) == set(_OUTPUTS)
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
                elif name in {f"_source_{key}" for key in _OUTPUTS}:
                    differences.add("source_info_tokens")
                else:
                    differences.add(name)
    assert differences == expected_differences


@pytest.mark.xfail(
    strict=True,
    reason="ITL-1948 is awaiting the decision on supplying a separate team name",
)
def test_different_team_name_changes_only_source_identity_and_provenance() -> None:
    """Pin the exact differences once the writer can supply a separate team name."""
    database = InMemoryArrowDatabase()
    job, (node,) = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    _assert_equivalent(
        _open_discovered(database, node),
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
    first = _open_discovered(open_database(), node)
    assert first.as_table().num_rows == 2

    # Bind a new snapshot of the same keyed source, retaining both original rows.
    job.bind({"alpha": _input("alpha", 10, size=3)})
    _run(job, asynchronous)
    reader = open_database()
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
    assert reference.as_source().arrow_schemas[0].names == list(reversed(_TAGS))
    assert first.content_hash() == reference.content_hash()
    assert len(_CALLS) == 2
    _assert_equivalent(source, reference, rows=2, stored_column_order=True)


@pytest.mark.parametrize("name", ["daily", "side_effect_function"])
def test_discovery_uses_the_full_pipeline_folder_from_any_view(name: str) -> None:
    """Ordinary job folders include the writer's scope and survive reader scoping."""
    database = InMemoryArrowDatabase()
    job, (node,) = _job(database.at("shared"), _input("alpha", 10), name=name)
    _run(job, asynchronous=False)
    (root_entry,) = discover_function_results(database)
    (scoped_entry,) = discover_function_results(database.at("shared", name))

    assert root_entry.pipeline_name == scoped_entry.pipeline_name == ("shared", name)
    assert root_entry.as_source().source_id == scoped_entry.as_source().source_id
    assert node.job_name == (name,)
    assert root_entry.as_source().source_name.startswith(f"shared/{name}:")


def test_discovery_reports_a_pipeline_at_the_root_without_a_folder(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An empty job name leaves no folder for the default derived source ID."""
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10), name=())
    _run(job, asynchronous=False)

    assert discover_function_results(database) == ()
    assert "has no usable pipeline folder name" in caplog.text


def test_discovery_reads_a_separately_scoped_result_view_under_the_root() -> None:
    """The pipeline folder supplies the name when results live in a shared view."""
    database = InMemoryArrowDatabase()
    results = database.at("shared_results")
    job, (node,) = _job(database, _input("alpha", 10), result_database=results)
    _run(job, asynchronous=False)

    (entry,) = discover_function_results(database)
    assert entry.pipeline_name == job.name
    assert discover_function_results(results) == ()
    _assert_equivalent(entry.as_source(), node, rows=2)


def test_discovery_rejects_an_output_type_that_disagrees_with_the_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mismatched stored type cannot produce an apparently valid source identity."""
    database = InMemoryArrowDatabase()
    job, _ = _job(database, _input("alpha", 10))
    _run(job, asynchronous=False)
    read = database.get_all_records

    def read_wrong_output_type(
        record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        table = read(record_path, record_id_column)
        if table is None or record_path[-1] != "rdb_v1":
            return table
        index = table.schema.get_field_index("ratio")
        return table.set_column(index, "ratio", pa.nulls(table.num_rows, pa.string()))

    monkeypatch.setattr(database, "get_all_records", read_wrong_output_type)
    with pytest.raises(InputValidationError, match="stored output schema differs"):
        discover_function_results(database)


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
