"""A refused database during an extension leaves a loaded job as it was (ITL-2095)."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import UnstorableColumnError
from orcapod.sources import ArrowTableSource


@function_pod(output_keys=("a", "A"))
def _case_pair(signal: int | None, load: int | None) -> tuple[int, int]:
    """Two outputs whose names differ only in case: Delta cannot store them."""
    return (signal or 0) + (load or 0), (signal or 0) * (load or 0)


def _source() -> ArrowTableSource:
    return ArrowTableSource(
        pa.table(
            {
                "id": [1, 2],
                "group": ["a", "b"],
                "x": [2, 3],
                "y": [4, 6],
            }
        ),
        tag_columns=["id", "group"],
        tag_only_columns=True,
        source_id="input",
    )


def _rows(job: PipelineJob, label: str) -> list[dict[str, object]]:
    return job.nodes[label].as_table().sort_by("id").to_pylist()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_refused_extension_keeps_the_loaded_view(
    tmp_path: Path, use_async: bool
) -> None:
    database = DeltaTableDatabase(tmp_path / "db")
    source = _source()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="signal", y="load", label="first")
    _ = original.run()
    database.flush()
    saved = tmp_path / "view.json"
    original.save(saved)
    expected_rows = _rows(original, "first")

    job = PipelineJob.load(saved, database)
    job.bind(sources={"input": source})
    slot = job.nodes["input"]
    before_nodes = dict(job.nodes)
    with pytest.raises(UnstorableColumnError, match="differ only in case"):
        with job:
            _ = _case_pair.pod(job.first, label="refused")

    # The job is still the loaded view: same nodes, same slot, still loaded.
    assert job.nodes == before_nodes
    assert job.nodes["input"] is slot
    assert job._loaded  # pyright: ignore[reportPrivateUsage]  # the state ITL-2095 is about
    assert slot._get_binding_owner() is job  # pyright: ignore[reportPrivateUsage]  # the slot was not detached

    # It saves its previous view and reads its stored rows.
    resaved = tmp_path / "resaved.json"
    job.save(resaved)
    assert PipelineJob.load(resaved, database).nodes.keys() == before_nodes.keys()
    _ = job.run(load_only=True)
    assert _rows(job, "first") == expected_rows

    # A full run, sync or async, is unaffected.
    if use_async:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()
    assert _rows(job, "first") == expected_rows
