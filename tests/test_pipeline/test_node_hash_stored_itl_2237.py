"""Every stored pipeline and operator-cache row holds its writer's node hash (ITL-2237).

A function node's pipeline table (``pdb_v3``) and an operator node's cache
(``odb_v4``) are scoped by the pipeline hash, so one table holds the rows of every
node with that structure, also of nodes bound to the same sources under other
slot names (one content hash, two node hashes). Each row stores the node hash of
the node that wrote it, labelled (``__node_hash``, ``large_binary``), and a stored
view keeps the rows that hold both its content hash and its node hash.

Every test has two tag columns and two data columns (and two outputs), and runs
on the sync and the async route.
"""

from __future__ import annotations

import json
import uuid
from collections import Counter
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import Pipeline, PipelineJob, discover_function_results, function_pod
from orcapod.contexts.stored import CURRENT_LAYOUTS, tables_of_another_layout
from orcapod.core import row_ids
from orcapod.core.identity_chains import NODE_HASH_LABEL
from orcapod.core.nodes import SourceNode
from orcapod.core.operators import Join, SelectDataColumns
from orcapod.core.sources import ArrowTableSource, CachedSource, DerivedSource
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.base import InvocationGraph
from orcapod.pipeline.pod_invocation import OperatorInvocation
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.system_constants import (
    OPERATOR_DB_SCHEMA_VERSION,
    PIPELINE_DB_SCHEMA_VERSION,
    constants,
)
from orcapod.types import CacheMode

ORCHESTRATORS = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}
ORCHESTRATOR = pytest.mark.parametrize("orchestrator", ["sync", "async"])
KEY = "__key"

calls: Counter[tuple[int, float]] = Counter()


@pytest.fixture(autouse=True)
def _reset() -> None:
    calls.clear()


@function_pod(output_keys=["total", "scaled"])
def combine(x: int, w: float) -> tuple[float, float]:
    calls[(x, w)] += 1
    return x + w, x * w


TAGS = pa.schema(
    [
        pa.field("subject", pa.large_string(), nullable=False),
        pa.field("session", pa.int64(), nullable=False),
    ]
)
DATA = pa.schema(
    [
        pa.field("x", pa.int64(), nullable=False),
        pa.field("w", pa.float64(), nullable=False),
    ]
)


def _source(source_id: str = "units") -> ArrowTableSource:
    """Three rows, two tags and two data columns."""
    table = pa.Table.from_arrays(
        [
            pa.array(["m1", "m1", "m2"], pa.large_string()),
            pa.array([1, 2, 1], pa.int64()),
            pa.array([10, 20, 30], pa.int64()),
            pa.array([0.5, 1.5, 2.5], pa.float64()),
        ],
        schema=pa.schema([*TAGS, *DATA]),
    )
    return ArrowTableSource(
        table,
        tag_columns=["subject", "session"],
        tag_only_columns=True,
        source_id=source_id,
    )


def _job(
    database: Any,
    slot_name: str,
    *,
    result_database: Any = None,
    name: str = "shared",
) -> PipelineJob:
    """``slot -> combine (fn) -> sel``, ``sel`` a logging operator, bound to one source."""
    slot = SourceNode(name=slot_name, tag_schema=TAGS, data_schema=DATA)
    job = PipelineJob(name=name, database=database, result_database=result_database)
    with job:
        fn: Any = combine.pod(slot, label="fn")
        SelectDataColumns(["total", "scaled"])(fn, label="sel")
    job.bind(sources={slot_name: _source()})
    job.nodes["sel"].attach_databases(  # pyright: ignore[reportAttributeAccessIssue]  # an operator node
        pipeline_database=database.at(name), cache_mode=CacheMode.LOG
    )
    return job


def _run(job: PipelineJob, orchestrator: str, **options: Any) -> None:
    _ = job.run(orchestrator=ORCHESTRATORS[orchestrator](), **options)


def _paths(database: Any, layout: str) -> list[tuple[str, ...]]:
    return [p for p in database.list_table_paths(()) if p[-1] == layout]


def _table(database: Any, layout: str) -> pa.Table:
    (path,) = _paths(database, layout)
    records = database.get_all_records(path, record_id_column=KEY)
    assert records is not None
    return records


def _totals(rows: pa.Table | None) -> list[float]:
    return (
        []
        if rows is None
        else sorted(cast("list[float]", rows.column("total").to_pylist()))
    )


def _sorted(table: pa.Table, column: str) -> list[bytes]:
    return sorted(cast("list[bytes]", table.column(column).to_pylist()))


TOTALS = [10.5, 21.5, 32.5]


@ORCHESTRATOR
def test_every_stored_row_holds_its_writers_node_hash(orchestrator: str) -> None:
    """``pdb_v3`` and ``odb_v4`` rows hold the node hash, labelled, as large_binary."""
    database = InMemoryArrowDatabase()
    job = _job(database, "units")
    _run(job, orchestrator)
    database.flush()
    assert PIPELINE_DB_SCHEMA_VERSION == "pdb_v3"
    assert OPERATOR_DB_SCHEMA_VERSION == "odb_v4"
    assert {"pdb_v3", "odb_v4"} <= CURRENT_LAYOUTS
    for layout, label in (("pdb_v3", "fn"), ("odb_v4", "sel")):
        stored = _table(database, layout)
        assert stored.num_rows == 3
        field = stored.schema.field(constants.NODE_HASH_COL)
        assert field.type == pa.large_binary()
        node = job.nodes[label]
        assert set(stored.column(constants.NODE_HASH_COL).to_pylist()) == {
            node.node_hash().to_prefixed_digest()
        }
        # The labelled form: a hash stored as a value carries its label.
        assert (
            node.node_hash()
            .to_prefixed_digest()
            .startswith(f"{NODE_HASH_LABEL}:".encode())
        )
        # The column never reaches a reader.
        rows = job.nodes[label].as_table()
        assert constants.NODE_HASH_COL not in rows.column_names
        assert constants.NODE_HASH_COL not in (
            job.nodes[label].stored_source().as_table().column_names
        )


@ORCHESTRATOR
def test_the_node_hash_enters_no_entry_or_instance_id(orchestrator: str) -> None:
    """Two slot names give two node hashes and the same entry and instance ids."""
    first_db, second_db = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    first, second = _job(first_db, "units"), _job(second_db, "cells")
    _run(first, orchestrator)
    _run(second, orchestrator)
    assert first.nodes["fn"].node_hash() != second.nodes["fn"].node_hash()
    assert first.nodes["fn"].content_hash() == second.nodes["fn"].content_hash()
    for layout, column in (
        ("pdb_v3", row_ids.INSTANCE_ID_COL),
        ("odb_v4", "__pipeline_entry_id"),
    ):
        assert _sorted(_table(first_db, layout), column) == _sorted(
            _table(second_db, layout), column
        ), layout


def _foreign_copy(
    table: pa.Table, node_hash: bytes, key_columns: list[str]
) -> pa.Table:
    """The rows of ``table`` as another node (same content hash) would have stored them."""
    copy = table.set_column(
        table.schema.get_field_index(constants.NODE_HASH_COL),
        table.schema.field(constants.NODE_HASH_COL),
        pa.array([node_hash] * table.num_rows, pa.large_binary()),
    )
    for column in key_columns:
        copy = copy.set_column(
            copy.schema.get_field_index(column),
            copy.schema.field(column),
            pa.array(
                [uuid.uuid4().bytes for _ in range(copy.num_rows)], pa.large_binary()
            ),
        )
    return copy


FOREIGN = f"{NODE_HASH_LABEL}:".encode() + bytes(32)


@ORCHESTRATOR
def test_a_stored_view_leaves_out_rows_of_another_node_hash(orchestrator: str) -> None:
    """Rows of the same content hash under another node hash are not the node's.

    The rows are written outside the rule (a copy of the node's own rows with
    another node hash and another key), so each stored view meets rows that only
    the node hash tells apart.
    """
    database = InMemoryArrowDatabase()
    job = _job(database, "units")
    _run(job, orchestrator)
    database.flush()
    for layout, keys in (
        ("pdb_v3", [KEY, row_ids.RECORD_ID_COL]),
        ("odb_v4", [KEY]),
    ):
        (path,) = _paths(database, layout)
        stored = _table(database, layout)
        database.add_records(
            path, _foreign_copy(stored, FOREIGN, keys), record_id_column=KEY
        )
        database.flush()
        assert _table(database, layout).num_rows == 6
    function = job.nodes["fn"]
    operator = job.nodes["sel"]
    assert _totals(function.stored_source().as_table()) == TOTALS
    assert _totals(cast(Any, function).get_all_records()) == TOTALS
    entries, _ = cast(Any, function)._stored_provenance()
    assert entries.num_rows == 3
    assert _totals(operator.stored_source().as_table()) == TOTALS
    assert _totals(cast(Any, operator).get_all_records()) == TOTALS


def test_discovery_tells_two_node_hashes_of_one_content_hash_apart() -> None:
    """Discovered results are one entry per content hash and node hash."""
    database = InMemoryArrowDatabase()
    job = _job(database, "units")
    _run(job, "sync")
    database.flush()
    (path,) = _paths(database, "pdb_v3")
    stored = _table(database, "pdb_v3")
    database.add_records(
        path,
        _foreign_copy(stored.slice(0, 2), FOREIGN, [KEY, row_ids.RECORD_ID_COL]),
        record_id_column=KEY,
    )
    database.flush()
    entries = discover_function_results(database)
    assert len(entries) == 2
    assert {entry.node_content_hash for entry in entries} == {
        job.nodes["fn"].content_hash()
    }
    by_node = {
        entry.node_hash.to_prefixed_digest(): entry
        for entry in entries
        if entry.node_hash is not None
    }
    own = by_node[job.nodes["fn"].node_hash().to_prefixed_digest()]
    foreign = by_node[FOREIGN]
    assert own.pipeline_record_count == 3
    assert foreign.pipeline_record_count == 2
    assert _totals(own.stored_source().as_table()) == TOTALS
    assert _totals(foreign.stored_source().as_table()) == TOTALS[:2]


@ORCHESTRATOR
def test_an_empty_pipeline_table_is_rebuilt_from_stored_results_without_a_call(
    orchestrator: str,
) -> None:
    """A run over a new, empty pipeline table reuses the result table (``rdb_v1``).

    The cheap recompute after the layout bump: the result table keeps its path, so
    every pipeline row is rebuilt from stored results with no function call and
    with the same instance ids; the operator recomputes its cache.
    """
    results = InMemoryArrowDatabase()
    before = InMemoryArrowDatabase()
    _run(_job(before, "units", result_database=results), orchestrator)
    assert sum(calls.values()) == 3
    calls.clear()

    after = InMemoryArrowDatabase()
    job = _job(after, "units", result_database=results)
    _run(job, orchestrator)
    after.flush()
    assert sum(calls.values()) == 0
    assert _totals(job.nodes["fn"].stored_source().as_table()) == TOTALS
    assert _sorted(_table(after, "pdb_v3"), row_ids.INSTANCE_ID_COL) == _sorted(
        _table(before, "pdb_v3"), row_ids.INSTANCE_ID_COL
    )
    assert not _table(after, "pdb_v3").column("__computed").to_pylist().count(True)
    assert _totals(job.nodes["sel"].stored_source().as_table()) == TOTALS


@pytest.mark.parametrize("layout", ["pdb_v2", "odb_v3"])
def test_a_table_at_the_previous_layout_is_another_layout(layout: str) -> None:
    """The layouts before ITL-2237 are reported as another layout, never read."""
    assert layout not in CURRENT_LAYOUTS
    database = InMemoryArrowDatabase()
    for last in (layout, PIPELINE_DB_SCHEMA_VERSION, OPERATOR_DB_SCHEMA_VERSION):
        database.add_records(
            ("fn", "a" * 64, last),
            pa.table({"v": pa.array([b"k"], pa.large_binary())}),
            record_id_column="v",
        )
    database.flush()
    assert tables_of_another_layout(database, ("fn",)) == [("fn", "a" * 64, layout)]


def _two_slot_names(database: Any) -> tuple[PipelineJob, PipelineJob]:
    return _job(database, "units"), _job(database, "cells")


@ORCHESTRATOR
def test_two_jobs_with_other_slot_names_each_see_their_own_rows(
    orchestrator: str, tmp_path: Path
) -> None:
    """Two jobs, one name, one source bound under two slot names, one database.

    The nodes share a content hash and a pipeline table, and have two node hashes.
    Each job's stored view, load-only run and read-only load see exactly its own
    rows; the second job computes nothing (one result table).
    """
    database = DeltaTableDatabase(tmp_path / "store")
    first, second = _two_slot_names(database)
    _run(first, orchestrator)
    _run(second, orchestrator)
    assert sum(calls.values()) == 3
    assert first.nodes["fn"].content_hash() == second.nodes["fn"].content_hash()
    assert first.nodes["fn"].node_hash() != second.nodes["fn"].node_hash()
    assert len(_paths(database, "pdb_v3")) == 1
    assert len(_paths(database, "odb_v4")) == 1
    for job in (first, second):
        for label in ("fn", "sel"):
            node = job.nodes[label]
            stored = node.stored_source().as_table()
            assert _totals(stored) == TOTALS, label
    for index, job in enumerate((first, second)):
        job.save(tmp_path / f"{index}.json")
        loaded = PipelineJob.load(tmp_path / f"{index}.json", database)
        slot = "units" if index == 0 else "cells"
        loaded.bind(sources={slot: _source()})
        _ = loaded.run(orchestrator=ORCHESTRATORS[orchestrator](), load_only=True)
        assert _totals(loaded.nodes["fn"].as_table()) == TOTALS
        view = PipelineJob.load(tmp_path / f"{index}.json", database, read_only=True)
        assert _totals(view.nodes["fn"].as_table()) == TOTALS
    for layout in ("pdb_v3", "odb_v4"):
        hashes = pc.unique(_table(database, layout).column(constants.NODE_HASH_COL))
        assert len(hashes) == 2, layout


class _CustomSelect(SelectDataColumns):
    """An operator subclass defined outside the library."""


@pytest.mark.parametrize("graph_type", [Pipeline, PipelineJob])
def test_recording_a_custom_operator_is_refused(graph_type: type) -> None:
    """A capture refuses an operator class defined outside the library (ITL-2269)."""
    graph = graph_type(name="shared")
    with graph:
        with pytest.raises(
            ValueError,
            match=r"_CustomSelect: custom operators are not supported for now",
        ):
            _CustomSelect(["x", "w"])(_source(), label="custom")
        SelectDataColumns(["x", "w"])(_source(), label="library")
    assert "custom" not in graph.nodes
    assert "library" in graph.nodes


@pytest.mark.parametrize("graph_type", [Pipeline, PipelineJob])
def test_rebuilding_from_invocations_refuses_a_custom_operator(
    graph_type: type,
) -> None:
    """``from_invocations`` applies the capture's custom-operator refusal (PR 762)."""
    pipeline = Pipeline(name="shared")
    with pipeline:
        SelectDataColumns(["x", "w"])(_source(), label="library")
    graph = pipeline.to_invocations()
    (library,) = graph.invocations
    custom = OperatorInvocation(
        _CustomSelect(["x", "w"]), tuple(library.input_streams), label="custom"
    )
    with pytest.raises(
        ValueError,
        match=r"_CustomSelect: custom operators are not supported for now",
    ):
        graph_type.from_invocations(
            InvocationGraph((library, custom), graph.source_streams), name="shared"
        )


@ORCHESTRATOR
def test_a_loaded_job_reads_by_the_node_hashes_its_file_records(
    orchestrator: str, tmp_path: Path
) -> None:
    """``run.node_hashes`` records each node's node hash; a loaded job reads by it.

    Rows of the same content hash under another node hash, written after the save,
    stay out of the loaded job's views: a read-only load and a load-only run.
    """
    database = DeltaTableDatabase(tmp_path / "store")
    job = _job(database, "units")
    _run(job, orchestrator)
    job.save(tmp_path / "job.json")
    saved = json.loads((tmp_path / "job.json").read_text())
    assert saved["run"]["node_hashes"] == {
        label: job.nodes[label].node_hash().to_string() for label in ("fn", "sel")
    }
    (path,) = _paths(database, "pdb_v3")
    stored = database.get_all_records(path, record_id_column=KEY)
    assert stored is not None
    database.add_records(
        path,
        _foreign_copy(stored, FOREIGN, [KEY, row_ids.RECORD_ID_COL]),
        record_id_column=KEY,
    )
    database.flush()
    view = PipelineJob.load(tmp_path / "job.json", database, read_only=True)
    assert _totals(view.nodes["fn"].as_table()) == TOTALS
    loaded = PipelineJob.load(tmp_path / "job.json", database)
    loaded.bind(sources={"units": _source()})
    _ = loaded.run(orchestrator=ORCHESTRATORS[orchestrator](), load_only=True)
    assert _totals(loaded.nodes["fn"].as_table()) == TOTALS
    assert _totals(loaded.nodes["fn"].stored_source().as_table()) == TOTALS


def _in_content_hash_scope(job: PipelineJob) -> PipelineJob:
    """Put the job's function and operator nodes in ``table_scope="content_hash"``.

    A job builds its nodes in the default scope; the scope is a node's own
    setting, kept when the job compiles again.
    """
    for label in ("fn", "sel"):
        node = cast(Any, job.nodes[label])
        node._table_scope = "content_hash"
        node._node_identity_path_cache = None
    return job


@ORCHESTRATOR
def test_two_jobs_with_other_slot_names_each_see_their_own_rows_in_content_hash_scope(
    orchestrator: str, tmp_path: Path
) -> None:
    """In ``content_hash`` scope the table is the content hash's, so two jobs that
    bind one source under two slot names share it too (review items on PR 762).

    Every stored view of each job (the function's stored source, records and
    provenance, the operator's stored source and records) keeps the rows of its
    own node hash only.
    """
    database = DeltaTableDatabase(tmp_path / "store")
    first = _in_content_hash_scope(_job(database, "units"))
    second = _in_content_hash_scope(_job(database, "cells"))
    _run(first, orchestrator)
    _run(second, orchestrator)
    assert sum(calls.values()) == 3
    assert first.nodes["fn"].content_hash() == second.nodes["fn"].content_hash()
    assert first.nodes["fn"].node_hash() != second.nodes["fn"].node_hash()
    for layout in ("pdb_v3", "odb_v4"):
        (path,) = _paths(database, layout)
        assert any(part.startswith("instance:") for part in path), path
        stored = _table(database, layout)
        assert stored.num_rows == 6, layout
        assert len(pc.unique(stored.column(constants.NODE_HASH_COL))) == 2, layout
    for job in (first, second):
        for label in ("fn", "sel"):
            node = cast(Any, job.nodes[label])
            assert _totals(node.stored_source().as_table()) == TOTALS, label
            assert _totals(node.get_all_records()) == TOTALS, label
        entries, _ = cast(Any, job.nodes["fn"])._stored_provenance()
        assert entries.num_rows == 3
        assert set(entries.column(constants.NODE_HASH_COL).to_pylist()) == {
            job.nodes["fn"].node_hash().to_prefixed_digest()
        }


@ORCHESTRATOR
def test_a_rewired_loaded_job_writes_under_its_new_node_hash(
    orchestrator: str, tmp_path: Path
) -> None:
    """A loaded node whose input is rewired writes under its current node hash.

    Review items on PR 762: the node hash saved with a loaded node names the rows
    of its saved run, never the rows a run of another wiring writes. The job binds
    one source to two slots; the loaded ``fn`` is moved from ``units`` to
    ``cells`` (one content hash, another node hash, and so for ``sel`` after it),
    and its run writes new rows under the new node hashes, read back by them; the
    saved file then records the new node hashes.
    """
    database = DeltaTableDatabase(tmp_path / "store")
    units = SourceNode(name="units", tag_schema=TAGS, data_schema=DATA)
    cells = SourceNode(name="cells", tag_schema=TAGS, data_schema=DATA)
    job = PipelineJob(name="shared", database=database)
    with job:
        fn: Any = combine.pod(units, label="fn")
        SelectDataColumns(["total", "scaled"])(fn, label="sel")
        SelectDataColumns(["x"])(cells, label="other")
    source = _source()
    job.bind(sources={"units": source, "cells": source})
    job.nodes["sel"].attach_databases(  # pyright: ignore[reportAttributeAccessIssue]  # an operator node
        pipeline_database=database.at("shared"), cache_mode=CacheMode.LOG
    )
    _run(job, orchestrator)
    job.save(tmp_path / "job.json")
    saved = {label: job.nodes[label].node_hash() for label in ("fn", "sel")}

    loaded = PipelineJob.load(tmp_path / "job.json", database)
    again = _source()
    loaded.bind(sources={"units": again, "cells": again})
    loaded.nodes["sel"].attach_databases(  # pyright: ignore[reportAttributeAccessIssue]  # an operator node
        pipeline_database=database.at("shared"), cache_mode=CacheMode.LOG
    )
    loaded.nodes["fn"].upstreams = (loaded.nodes["cells"],)
    rewired = {label: loaded.nodes[label].node_hash() for label in ("fn", "sel")}
    for label in ("fn", "sel"):
        assert rewired[label] != saved[label], label
    assert loaded.nodes["fn"].content_hash() == job.nodes["fn"].content_hash()
    retained = {}
    for label in ("fn", "sel"):
        node = loaded.nodes[label]
        assert node.stored_source().source_id.endswith(saved[label].to_string())
        assert _totals(node.stored_source().as_table()) == TOTALS
        retained[label] = node.stored_source()
        assert retained[label].source_id.endswith(saved[label].to_string())
    _run(loaded, orchestrator)
    # A source kept from before the run names the run's writer once the node
    # reads that run's rows (CodeRabbit on PR 762), as a fresh source does.
    for label in ("fn", "sel"):
        assert retained[label].source_id.endswith(rewired[label].to_string()), label
        assert (
            retained[label].source_id == loaded.nodes[label].stored_source().source_id
        ), label
    database.flush()
    for layout, label in (("pdb_v3", "fn"), ("odb_v4", "sel")):
        stored = _table(database, layout)
        assert stored.num_rows == 6, layout
        held = Counter(stored.column(constants.NODE_HASH_COL).to_pylist())
        assert held == {
            saved[label].to_prefixed_digest(): 3,
            rewired[label].to_prefixed_digest(): 3,
        }, layout
        source = loaded.nodes[label].stored_source()
        assert source.source_id.endswith(rewired[label].to_string())
        assert _totals(source.as_table()) == TOTALS
    loaded.save(tmp_path / "rewired.json")
    recorded = json.loads((tmp_path / "rewired.json").read_text())
    for label in ("fn", "sel"):
        assert recorded["run"]["node_hashes"][label] == rewired[label].to_string()
    previous = PipelineJob.load(tmp_path / "job.json", database, read_only=True)
    for label in ("fn", "sel"):
        source = previous.nodes[label]
        assert isinstance(source, DerivedSource)
        assert source.source_id.endswith(saved[label].to_string())
        assert _totals(source.as_table()) == TOTALS


@ORCHESTRATOR
def test_a_replay_in_content_hash_scope_reads_only_its_own_rows(
    orchestrator: str, tmp_path: Path
) -> None:
    """Replay each job from the same content-scoped operator table."""
    database = DeltaTableDatabase(tmp_path / "store")
    first = _in_content_hash_scope(_job(database, "units"))
    second = _in_content_hash_scope(_job(database, "cells"))
    _run(first, orchestrator)
    _run(second, orchestrator)
    assert _table(database, "odb_v4").num_rows == 6
    for job in (first, second):
        operator = cast(Any, job.nodes["sel"])
        operator.attach_databases(
            pipeline_database=database.at("shared"), cache_mode=CacheMode.REPLAY
        )
        operator.clear_cache()
        _run(job, orchestrator)
        replayed = operator.as_table()
        assert replayed.num_rows == 3
        assert _totals(replayed) == TOTALS


# The runtime offset of ``shifted``: a value the function's identity does not see,
# so two jobs that store under one key would show each other's values.
_offset: list[float] = [0.0]


@function_pod(output_keys=["total", "scaled"])
def shifted(x: int, w: float) -> tuple[float, float]:
    """``combine`` plus ``_offset``, which its identity does not see.

    Two jobs that run it with other offsets store other values under one
    function identity, so a read that served another writer's rows would show.
    """
    return x + w + _offset[0], x * w


def _multi_slot_job(
    database: DeltaTableDatabase,
    result_database: DeltaTableDatabase,
    slots: tuple[str, str],
) -> PipelineJob:
    """``Join`` of two slots, then ``shifted`` (fn) and a logging ``sel``.

    Each job gets its own result database: ``shifted``'s results are memoized by
    input hash, and the offset is outside its identity, so a shared result
    database would serve the first job's values to the second.
    """
    left_name, right_name = slots
    left = SourceNode(
        name=left_name, tag_schema=TAGS, data_schema=pa.schema([DATA.field("x")])
    )
    right = SourceNode(
        name=right_name, tag_schema=TAGS, data_schema=pa.schema([DATA.field("w")])
    )
    job = PipelineJob(name="shared", database=database, result_database=result_database)
    with job:
        joined = Join()(left, right, label="joined")
        fn = shifted.pod(joined, label="fn")
        SelectDataColumns(["total", "scaled"])(fn, label="sel")
    job.bind(sources=_multi_slot_sources(slots))
    cast(Any, job.nodes["sel"]).attach_databases(
        pipeline_database=database.at("shared"), cache_mode=CacheMode.LOG
    )
    return job


def _multi_slot_sources(slots: tuple[str, str]) -> dict[str, StreamProtocol]:
    """The tag columns with ``x`` for the first slot and with ``w`` for the second."""
    table = _source().as_table()
    return {
        slot: ArrowTableSource(
            table.select([*TAGS.names, column]),
            tag_columns=TAGS.names,
            tag_only_columns=True,
            source_id=source_id,
        )
        for slot, column, source_id in zip(
            slots, ("x", "w"), ("left", "right"), strict=True
        )
    }


SLOTS = (("units", "probes"), ("cells", "sensors"))


@ORCHESTRATOR
@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
@pytest.mark.parametrize("scope", ["pipeline_hash", "content_hash"])
def test_two_multi_slot_jobs_read_only_their_own_distinct_values(
    orchestrator: str, order: tuple[int, int], scope: str, tmp_path: Path
) -> None:
    """Two jobs, one content hash, two node hashes, other values: each reads its own."""
    database = DeltaTableDatabase(tmp_path / "store")
    results = [DeltaTableDatabase(tmp_path / f"result{index}") for index in (0, 1)]
    jobs = [_multi_slot_job(database, results[index], SLOTS[index]) for index in (0, 1)]
    if scope == "content_hash":
        for job in jobs:
            _in_content_hash_scope(job)
    for label in ("fn", "sel"):
        assert (
            jobs[0].nodes[label].content_hash() == jobs[1].nodes[label].content_hash()
        )
        assert jobs[0].nodes[label].node_hash() != jobs[1].nodes[label].node_hash()
    try:
        for index in order:
            _offset[0] = 100.0 * index
            _run(jobs[index], orchestrator)
    finally:
        _offset[0] = 0.0
    for layout in ("pdb_v3", "odb_v4"):
        assert _table(database, layout).num_rows == 6
    for index, job in enumerate(jobs):
        expected = [total + 100.0 * index for total in TOTALS]
        for label in ("fn", "sel"):
            node = cast(Any, job.nodes[label])
            assert _totals(node.get_all_records()) == expected
            source = node.stored_source()
            assert _totals(source.as_table()) == expected
            assert (
                _totals(DerivedSource.from_config(source.to_config()).as_table())
                == expected
            )
        trace = cast(Any, job.nodes["fn"]).trace(
            {"subject": "m1", "session": 1}, "total"
        )
        assert len(trace.roots) == 1
        saved_path = tmp_path / f"{index}.json"
        job.save(saved_path)
        saved = json.loads(saved_path.read_text())
        assert saved["run"]["expected_rows"]["fn"] == 3
        view = PipelineJob.load(
            saved_path, database, result_database=results[index], read_only=True
        )
        assert _totals(view.nodes["fn"].as_table()) == expected
        assert _totals(view.nodes["sel"].as_table()) == expected
        loaded = PipelineJob.load(saved_path, database, result_database=results[index])
        loaded.bind(sources=_multi_slot_sources(SLOTS[index]))
        _ = loaded.run(orchestrator=ORCHESTRATORS[orchestrator](), load_only=True)
        assert _totals(loaded.nodes["fn"].as_table()) == expected
        found = discover_function_results(database, result_database=results[index])
        assert len(found) == 1
        assert found[0].node_hash == job.nodes["fn"].node_hash()
        assert _totals(found[0].stored_source().as_table()) == expected


# The rows ``flaky`` fails on: a runtime condition its identity does not see.
_fail_on: set[int] = set()


@function_pod(output_keys=["total", "scaled"])
def flaky(x: int, w: float) -> tuple[float, float]:
    """``combine``, failing on the rows in ``_fail_on``.

    Failing one row makes one writer store fewer rows than the other, so a
    cache that served the other writer's rows would show it in the row count.
    """
    if x in _fail_on:
        raise RuntimeError("fails on purpose")
    return x + w, x * w


def _flaky_job(database: Any, slot_name: str) -> PipelineJob:
    """``slot -> flaky (fn)``, bound to the three-row source."""
    slot = SourceNode(name=slot_name, tag_schema=TAGS, data_schema=DATA)
    job = PipelineJob(name="shared", database=database)
    with job:
        flaky.pod(slot, label="fn")
    job.bind(sources={slot_name: _source()})
    return job


@ORCHESTRATOR
@pytest.mark.parametrize("complete_first", [True, False])
def test_a_cache_over_one_jobs_stored_source_never_serves_anothers(
    orchestrator: str, complete_first: bool, tmp_path: Path
) -> None:
    """Default stored-source ids name the writer (Codex review of 3d3cc3e).

    Two jobs of one name bind one source under two slot names; the second job's
    function fails on one row, so it stores two. Their stored sources, live and
    discovered (with a surrogate name), have two ids, so two caches in one
    database keep two tables and each serves its own rows only, whichever is
    read first.
    """
    database = DeltaTableDatabase(tmp_path / "store")
    complete, partial = _flaky_job(database, "units"), _flaky_job(database, "cells")
    _fail_on.add(30)
    try:
        _run(partial, orchestrator)
    finally:
        _fail_on.clear()
    _run(complete, orchestrator)
    database.flush()
    live = {
        "complete": complete.nodes["fn"].stored_source(),
        "partial": partial.nodes["fn"].stored_source(),
    }
    found = discover_function_results(database)
    assert len(found) == 2
    discovered = {
        "complete" if entry.pipeline_record_count == 3 else "partial": (
            entry.stored_source(pipeline_name="surrogate")
        )
        for entry in found
    }
    expected = {"complete": TOTALS, "partial": TOTALS[:2]}
    order = ["complete", "partial"] if complete_first else ["partial", "complete"]
    for sources, cache_name in ((live, "live"), (discovered, "discovered")):
        for which, job in (("complete", complete), ("partial", partial)):
            node = job.nodes["fn"]
            name = "shared" if cache_name == "live" else "surrogate"
            assert sources[which].source_id == (
                f"derived_v1:{name}:{node.content_hash().to_string()}:"
                f"{node.node_hash().to_string()}"
            )
        cache = DeltaTableDatabase(tmp_path / cache_name)
        for which in order:
            cached = CachedSource(sources[which], cache)
            assert _totals(cached.as_table()) == expected[which], (cache_name, which)
