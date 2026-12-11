"""The jobs of the node-hash migration tests (ITL-2239).

Kept apart from the tests so that the same code runs with the Orcapod release
before ITL-2237: ``fixtures/node_hash_migration`` holds the tables and saved jobs
that version wrote (``pdb_v2``, ``odb_v3``), made by ``write_fixture`` below,
imported (never run as ``__main__``, which would save the pods under that module):
``uv run python -c "from pathlib import Path; from
tests.test_pipeline.node_hash_migration_scenario import write_fixture;
write_fixture(Path('<folder>'))"`` in a checkout of that release with this file
copied in. The pods are saved with this module's path: never move or rename it.

Two jobs share one database and one job name, and bind the same source under two
slot names (``a`` and ``b``): every node has one content hash in both and two node
hashes. Each job has two function nodes and two logging operator nodes, over two
tag columns and three data columns, and one operator that stores nothing.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pyarrow as pa

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes import SourceNode
from orcapod.core.operators import DropDataColumns, SelectDataColumns
from orcapod.core.sources import ArrowTableSource
from orcapod.types import CacheMode

JOB_NAME = "shared"
SLOTS = ("a", "b")
FIXTURE = Path(__file__).parent / "fixtures" / "node_hash_migration"

# Every call of a pod, for the tests that check that nothing is computed.
CALLS: list[str] = []


@function_pod(output_keys=["total", "scaled"])
def combine(x: int, w: float, label: str) -> tuple[float, float]:
    """Two outputs from three inputs; ``scaled`` is ``-0.0`` for a ``-0.0`` weight."""
    CALLS.append("combine")
    return x + w + len(label), x * w


@function_pod(output_keys=["doubled"])
def double(total: float) -> float:
    """One output from an operator's output."""
    CALLS.append("double")
    return total * 2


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
        pa.field("label", pa.large_string(), nullable=False),
    ]
)


def source(rows: int = 3) -> ArrowTableSource:
    """``rows`` rows (at most four), two tags and three data columns."""
    table = pa.Table.from_arrays(
        [
            pa.array(["m1", "m1", "m2", "m2"][:rows], pa.large_string()),
            pa.array([1, 2, 1, 2][:rows], pa.int64()),
            pa.array([10, 20, 30, 40][:rows], pa.int64()),
            pa.array([0.5, -0.0, 2.5, 3.5][:rows], pa.float64()),
            pa.array(["p", "q", "r", "s"][:rows], pa.large_string()),
        ],
        schema=pa.schema([*TAGS, *DATA]),
    )
    return ArrowTableSource(
        table,
        tag_columns=["subject", "session"],
        tag_only_columns=True,
        source_id="units",
    )


def job(database: Any, slot_name: str, *, rows: int = 3) -> PipelineJob:
    """``slot -> fn -> sel (logged) -> fn2``, ``fn -> keep (logged) -> drop``."""
    slot = SourceNode(name=slot_name, tag_schema=TAGS, data_schema=DATA)
    built = PipelineJob(name=JOB_NAME, database=database)
    with built:
        fn: Any = combine.pod(slot, label="fn")
        sel: Any = SelectDataColumns(["total"])(fn, label="sel")
        double.pod(sel, label="fn2")
        keep: Any = SelectDataColumns(["total", "scaled"])(fn, label="keep")
        DropDataColumns(["scaled"])(keep, label="drop")
    built.bind(sources={slot_name: source(rows)})
    for label in ("sel", "keep"):
        built.nodes[label].attach_databases(
            pipeline_database=database.at(JOB_NAME), cache_mode=CacheMode.LOG
        )
    return built


def write_fixture(root: Path) -> None:
    """Run both jobs over a Delta database at ``root / "db"`` and save them.

    The saved files name the database by a path relative to ``root``: the tests
    give the database explicitly.
    """
    from orcapod.databases import DeltaTableDatabase

    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    database = DeltaTableDatabase(root / "db")
    for slot_name in SLOTS:
        built = job(database, slot_name)
        _ = built.run()
        path = root / f"job_{slot_name}.json"
        built.save(path)
        path.write_text(path.read_text().replace(str(root.resolve()), "."))


# ------------------------------------------------- further stores (Codex review)

SEPARATE_FIXTURE = Path(__file__).parent / "fixtures" / "node_hash_migration_separate"
NESTED_FIXTURE = Path(__file__).parent / "fixtures" / "node_hash_migration_nested"
CUSTOM_FIXTURE = Path(__file__).parent / "fixtures" / "node_hash_migration_custom"


class KeepColumns(SelectDataColumns):
    """A custom operator: a subclass of a built-in one, so its node hash is
    undefined (ITL-2237) and the rows it and every step after it store carry a
    null node hash."""


def separate_job(root: Path, slot_name: str) -> PipelineJob:
    """``job`` over one pipeline database and a result database of its own.

    The two jobs compute their results apart, so their function results have
    other ids and the operator rows over them other source info tokens: the
    shared operator tables hold six rows, three of each job.
    """
    from orcapod.databases import DeltaTableDatabase

    database = DeltaTableDatabase(root / "db")
    results = DeltaTableDatabase(root / f"results_{slot_name}")
    slot = SourceNode(name=slot_name, tag_schema=TAGS, data_schema=DATA)
    built = PipelineJob(name=JOB_NAME, database=database, result_database=results)
    with built:
        fn: Any = combine.pod(slot, label="fn")
        sel: Any = SelectDataColumns(["total"])(fn, label="sel")
        double.pod(sel, label="fn2")
        SelectDataColumns(["total", "scaled"])(fn, label="keep")
    built.bind(sources={slot_name: source()})
    for label in ("sel", "keep"):
        built.nodes[label].attach_databases(
            pipeline_database=database.at(JOB_NAME), cache_mode=CacheMode.LOG
        )
    return built


NESTED_DATA = pa.schema(
    [
        pa.field("x", pa.int64(), nullable=False),
        pa.field("w", pa.float64(), nullable=False),
    ]
)


def nested_source() -> ArrowTableSource:
    """Two rows whose ``w`` is a NaN and a ``-0.0``."""
    table = pa.Table.from_arrays(
        [
            pa.array(["m1", "m2"], pa.large_string()),
            pa.array([1, 2], pa.int64()),
            pa.array([10, 20], pa.int64()),
            pa.array([float("nan"), -0.0], pa.float64()),
        ],
        schema=pa.schema([*TAGS, *NESTED_DATA]),
    )
    return ArrowTableSource(
        table,
        tag_columns=["subject", "session"],
        tag_only_columns=True,
        source_id="floats",
    )


def nested_job(database: Any) -> PipelineJob:
    """``slot -> batch (Batch(2), logged)``: one row of two list-valued columns."""
    from orcapod.core.operators import Batch

    slot = SourceNode(name="floats", tag_schema=TAGS, data_schema=NESTED_DATA)
    built = PipelineJob(name="nested", database=database)
    with built:
        Batch(2)(slot, label="batch")
    built.bind(sources={"floats": nested_source()})
    built.nodes["batch"].attach_databases(
        pipeline_database=database.at("nested"), cache_mode=CacheMode.LOG
    )
    return built


def custom_job(database: Any) -> PipelineJob:
    """``slot -> fn -> custom (KeepColumns, logged) -> fn2``."""
    slot = SourceNode(name="a", tag_schema=TAGS, data_schema=DATA)
    built = PipelineJob(name="custom", database=database)
    with built:
        fn: Any = combine.pod(slot, label="fn")
        custom: Any = KeepColumns(["total"])(fn, label="custom")
        double.pod(custom, label="fn2")
    built.bind(sources={"a": source()})
    built.nodes["custom"].attach_databases(
        pipeline_database=database.at("custom"), cache_mode=CacheMode.LOG
    )
    return built


def _save(built: PipelineJob, root: Path, name: str) -> None:
    path = root / f"{name}.json"
    built.save(path)
    path.write_text(path.read_text().replace(str(root.resolve()), "."))


def write_further_fixtures() -> None:
    """Write ``SEPARATE_FIXTURE``, ``NESTED_FIXTURE`` and ``CUSTOM_FIXTURE``, as
    ``write_fixture`` writes its store (run with the release before ITL-2237)."""
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline.serialization import register_operator

    register_operator("KeepColumns", KeepColumns)
    for root in (SEPARATE_FIXTURE, NESTED_FIXTURE, CUSTOM_FIXTURE):
        if root.exists():
            shutil.rmtree(root)
        root.mkdir(parents=True)
    for slot_name in SLOTS:
        built = separate_job(SEPARATE_FIXTURE, slot_name)
        _ = built.run()
        _save(built, SEPARATE_FIXTURE, f"job_{slot_name}")
    built = nested_job(DeltaTableDatabase(NESTED_FIXTURE / "db"))
    _ = built.run()
    _save(built, NESTED_FIXTURE, "job")
    built = custom_job(DeltaTableDatabase(CUSTOM_FIXTURE / "db"))
    _ = built.run()
    _save(built, CUSTOM_FIXTURE, "job")
