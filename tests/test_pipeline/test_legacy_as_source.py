"""LEGACY: as_source() is a deprecated alias of stored_source().

``node.as_source()`` (function and operator job nodes) and ``entry.as_source()`` (an
entry of ``discover_function_results``) were renamed ``node.stored_source()`` (ITL-2219). The old name stays,
for existing users, as a thin alias that issues a ``FutureWarning`` on every call and
returns exactly what ``stored_source()`` returns; its removal is ITL-2220. These are the
only tests that call ``as_source()``.
"""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import pytest

import orcapod as op
from orcapod.core.nodes.stored_source_alias import (
    AS_SOURCE_DEPRECATION_MESSAGE,
    ENTRY_AS_SOURCE_DEPRECATION_MESSAGE,
)
from orcapod.core.operators import MapData
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    PipelineJob,
    SyncPipelineOrchestrator,
)
from orcapod.types import CacheMode

JOB = "legacy_as_source"

ORCHESTRATORS = pytest.mark.parametrize(
    "orchestrator",
    [SyncPipelineOrchestrator, AsyncPipelineOrchestrator],
    ids=["sync", "async"],
)
NODES = pytest.mark.parametrize("label", ["double", "renamed"])


@op.function_pod(output_keys=["y"])
def double(amp: float) -> float:
    """Double the amplitude."""
    return 2 * amp


def _job(orchestrator: type[Any], store: Any = None) -> PipelineJob:
    """A function node and a ``LOG`` operator node over it, run once."""
    store = InMemoryArrowDatabase() if store is None else store
    job = PipelineJob(name=JOB, database=store)
    source = op.sources.DictSource(
        [{"unit": i, "time": 10 * i, "amp": i - 0.5} for i in range(1, 4)],
        tag_columns=["unit", "time"],
        tag_only_columns=True,
        source_id="spikes",
    )
    with job:
        doubled = double.pod(source, label="double")
        _ = MapData({"y": "z"})(doubled, label="renamed")
    job.nodes["renamed"].attach_databases(
        pipeline_database=store.at(JOB), cache_mode=CacheMode.LOG
    )
    job.run(orchestrator=orchestrator())
    return job


def _rows(source: Any) -> list[dict[str, object]]:
    return sorted(source.as_table().to_pylist(), key=lambda row: str(row["unit"]))


@ORCHESTRATORS
@NODES
def test_as_source_equals_stored_source(orchestrator: type[Any], label: str) -> None:
    node = _job(orchestrator).nodes[label]
    stored = node.stored_source()
    with pytest.warns(FutureWarning):
        legacy = node.as_source()
    assert legacy.source_id == stored.source_id
    assert legacy.content_hash() == stored.content_hash()
    assert legacy.output_schema() == stored.output_schema()
    assert _rows(legacy) == _rows(stored)
    assert len(_rows(legacy)) == 3


@ORCHESTRATORS
@NODES
def test_as_source_warns_once_per_call_at_the_caller(
    orchestrator: type[Any], label: str
) -> None:
    node = _job(orchestrator).nodes[label]
    for _ in range(2):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            _ = node.as_source()
        future = [w for w in caught if issubclass(w.category, FutureWarning)]
        assert [str(w.message) for w in future] == [AS_SOURCE_DEPRECATION_MESSAGE]
        assert future[0].filename == __file__


@NODES
def test_as_source_passes_its_arguments_through(label: str) -> None:
    node = _job(SyncPipelineOrchestrator).nodes[label]
    stored = node.stored_source(source_id="given")
    with pytest.warns(FutureWarning, match=r"node\.as_source\(\) is deprecated"):
        legacy = node.as_source(source_id="given")
    assert legacy.source_id == stored.source_id
    assert _rows(legacy) == _rows(stored)


@NODES
def test_as_source_forwards_tags_as_data(label: str) -> None:
    node = _job(SyncPipelineOrchestrator).nodes[label]
    stored = node.stored_source({"time": "time_copy"}, source_id="copied")
    with pytest.warns(FutureWarning, match=r"node\.as_source\(\) is deprecated"):
        legacy = node.as_source({"time": "time_copy"}, source_id="copied")
    assert legacy.source_id == stored.source_id
    assert legacy.content_hash() == stored.content_hash()
    assert legacy.output_schema() == stored.output_schema()
    assert "time_copy" in legacy.keys()[1]
    assert _rows(legacy) == _rows(stored)


@pytest.mark.parametrize("pipeline_name", [None, "alias"])
def test_entry_as_source_equals_entry_stored_source(
    tmp_path: Path, pipeline_name: str | None
) -> None:
    _ = _job(SyncPipelineOrchestrator, DeltaTableDatabase(tmp_path / "store"))
    entries = op.discover_function_results(DeltaTableDatabase(tmp_path / "store"))
    assert len(entries) == 1
    entry = entries[0]
    stored = entry.stored_source(pipeline_name=pipeline_name)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        legacy = entry.as_source(pipeline_name=pipeline_name)
    future = [w for w in caught if issubclass(w.category, FutureWarning)]
    assert [str(w.message) for w in future] == [ENTRY_AS_SOURCE_DEPRECATION_MESSAGE]
    assert future[0].filename == __file__
    assert legacy.source_id == stored.source_id
    assert legacy.content_hash() == stored.content_hash()
    assert _rows(legacy) == _rows(stored)
    assert len(_rows(legacy)) == 3
