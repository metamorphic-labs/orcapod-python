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
