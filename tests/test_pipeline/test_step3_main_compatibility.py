"""Compare step 3 execution and public containers with the reviewed main."""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import sys
from dataclasses import asdict
from datetime import datetime, timezone, tzinfo
from itertools import count
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from deltalake import DeltaTable
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import StatusObserver
from orcapod.pipeline.observer import NoOpObserver
from orcapod.sources import DictSource
from orcapod.types import SchemaLike

ROOT = Path(__file__).resolve().parents[2]
MAIN = "813c51109ec5c4330bc5ce7e854089fe691a474a"
CALLS: list[int] = []


@function_pod(output_keys="out")
def double(x: int) -> int:
    CALLS.append(x)
    return x * 2


def source(name: str, value: int) -> DictSource:
    return DictSource(
        [{"id": 1, "x": value}, {"id": 2, "x": value + 1}],
        source_id=name,
        tag_columns=["id"],
        tag_only_columns=True,
    )


class FrozenClock(datetime):
    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz)


def stored_run(path: Path, mode: str) -> dict[str, Any]:
    """Freeze generated fields so every stored column can be compared."""
    CALLS.clear()
    database = DeltaTableDatabase(path / "data")
    observer = StatusObserver(status_database=DeltaTableDatabase(path / "status"))
    with PipelineJob("compat", database=database) as job:
        double.pod(source("a", 3), label="result_a")
        double.pod(source("b", 8), label="result_b")
    job.bind(sources={"a": source("left", 3), "b": source("right", 8)})
    results = count(1)
    statuses = count(50)
    correlations = count(100)
    with (
        patch(
            "orcapod.core.data_function.uuid7",
            side_effect=lambda: UUID(int=next(results)),
        ),
        patch("orcapod.core.result_cache.datetime", FrozenClock),
        patch("orcapod.core.nodes.function_node.datetime", FrozenClock),
        patch("orcapod.pipeline.status_observer.datetime", FrozenClock),
        patch(
            "orcapod.pipeline.status_observer.uuid7",
            side_effect=lambda: UUID(int=next(statuses)),
        ),
        patch("uuid.uuid4", side_effect=lambda: UUID(int=next(correlations) << 64)),
    ):
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
    tables = {}
    for log in path.rglob("_delta_log"):
        table = DeltaTable(str(log.parent)).to_pyarrow_table()
        tables[str(log.parent.relative_to(path))] = {
            "schema": str(table.schema),
            "rows": sorted(table.to_pylist(), key=repr),
        }
    summary_nodes = {
        label: {key: value for key, value in asdict(node).items() if key != "node_key"}
        for label, node in getattr(summary, "nodes_by_label", summary.nodes).items()
    }
    return {
        "calls": sorted(CALLS),
        "summary": {
            "nodes": summary_nodes,
            "job_name": summary.job_name,
            "load_only": summary.load_only,
            "target": summary.target,
            "unchecked_sources": summary.unchecked_sources,
            "ran_nothing": summary.ran_nothing,
            "lost_observer_events": summary.lost_observer_events,
            "conditions": summary.conditions,
            "limits": summary.limits,
            "restricted_source_ids": summary.restricted_source_ids,
        },
        "tables": tables,
    }


@pytest.fixture(scope="module")
def baseline(tmp_path_factory: pytest.TempPathFactory) -> Path | None:
    archive = subprocess.run(
        ["git", "archive", "--format=zip", MAIN, "src"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        return None
    path = tmp_path_factory.mktemp("step3-main")
    with ZipFile(io.BytesIO(archive.stdout)) as contents:
        contents.extractall(path)
    return path / "src"


def probe(package: Path, *args: str) -> dict[str, Any]:
    output = subprocess.check_output(
        [sys.executable, str(Path(__file__).resolve()), *args],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (package, ROOT)))},
        text=True,
    )
    return json.loads(output)


class CustomSelect(SelectDataColumns):
    """A plain custom operator without step 1 identity support."""


class NodeStarts(NoOpObserver):
    def __init__(self) -> None:
        self.addresses: dict[str, str] = {}

    @override
    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: SchemaLike | None = None
    ) -> None:
        self.addresses[node_label] = node_hash


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_legacy_keys_and_observer_addresses_survive_binding(mode: str) -> None:
    dataset = source("a", 3)
    with Pipeline("fallback") as blueprint:
        slot = SourceNode.from_stream(dataset, name="a")
        double.pod(CustomSelect(["x"])(slot, label="step"), label="result")
    job = PipelineJob.from_pipeline(blueprint, database=InMemoryArrowDatabase())
    keys = {attrs["label"]: key for key, attrs in job.graph.nodes.items()}
    assert keys["step"].startswith("legacy:")
    assert keys["result"].startswith("legacy:")
    for dataset in (dataset, source("replacement", 13)):
        job.bind(sources={"a": dataset})
        observer = NodeStarts()
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
        assert observer.addresses == keys
        assert set(summary.nodes) == {"result"}
        job.compile()
        assert {attrs["label"]: key for key, attrs in job.graph.nodes.items()} == keys
        assert set(job.graph.nodes) == set(keys.values())


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_run_rows_and_uri_match_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", str(tmp_path / "branch"), mode)
    assert actual["calls"] == [3, 4, 8, 9]
    assert set(actual["summary"]["nodes"]) == {"result_a", "result_b"}
    assert actual["summary"]["nodes"]["result_a"]["computed"] == 2
    assert actual["summary"]["nodes"]["result_b"]["computed"] == 2
    if baseline is not None:
        assert actual == probe(baseline, str(tmp_path / "main"), mode)


if __name__ == "__main__":
    print(json.dumps(stored_run(Path(sys.argv[1]), sys.argv[2]), default=str))
