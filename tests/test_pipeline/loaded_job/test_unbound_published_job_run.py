"""Fresh-process load-only runs identify branches skipped for unbound sources."""

from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import DeltaTableDatabase
from orcapod.pipeline.run_summary import RunSummary
from orcapod.sources import ArrowTableSource, DerivedSource

JOB_NAME = "published_readings"
DERIVED_JOB_NAME = "projected_readings"


def _source(name: str) -> ArrowTableSource:
    """Build the in-memory input to bind explicitly after loading."""
    return ArrowTableSource(
        pa.table({"site": ["a", "b"], "day": [1, 2], "x": [3, 4], "y": [8, 9]}),
        tag_columns=["site", "day"],
        tag_only_columns=True,
        source_id=name,
    )


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Create both saved jobs in a process separate from all readers."""
    root = tmp_path_factory.mktemp("published_readings")
    _ = _run_subprocess("write", str(root))
    return root


def _write_jobs(root: Path) -> None:
    """Write completed jobs and publish them in a local Delta repository."""
    db = DeltaTableDatabase(str(root / "store"))

    @function_pod(output_keys=("total", "difference"))
    def calculate(x: int | None, y: int | None) -> tuple[int, int]:
        """Produce two stored data columns."""
        assert x is not None and y is not None
        return x + y, y - x

    job = PipelineJob(name=JOB_NAME, database=db)
    with job:
        source = _source("readings")
        _ = source.select_data_columns(["x", "y"], label="direct")
        result = calculate.pod(source, label="calculated")
        _ = SelectDataColumns(["total", "difference"])(result, label="projected")
        _ = _source("other").select_data_columns(["x", "y"], label="independent")
    assert job.run().ok
    assert _operator(job, "projected").as_table().num_rows == 2
    job.save(root / f"{JOB_NAME}.json")
    repository = PipelineRepository(db)
    _ = repository.publish(job)

    stored = _stored_source(job)
    downstream = PipelineJob(name=DERIVED_JOB_NAME, database=db)
    with downstream:
        _ = stored.select_data_columns(["total", "difference"], label="selected")
    assert downstream.run().ok
    assert _operator(downstream, "selected").as_table().num_rows == 2
    downstream.save(root / f"{DERIVED_JOB_NAME}.json")
    _ = repository.publish(downstream)


def _stored_source(job: PipelineJob) -> DerivedSource:
    """Open the upstream function's stored result using a stable explicit name."""
    node = job.nodes["calculated"]
    assert isinstance(node, FunctionJobNode)
    return node.as_source(source_id="stored_readings")


def _operator(job: PipelineJob, label: str) -> OperatorJobNode:
    """Get a recorded operator node by label."""
    node = job.nodes[label]
    assert isinstance(node, OperatorJobNode)
    return node


def _run_subprocess(*args: str) -> str:
    """Run a writer or reader in a new interpreter and return its stderr."""
    completed = subprocess.run(
        [sys.executable, __file__, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stderr


def _binding_warnings(stderr: str) -> list[str]:
    """Find the pipeline job warnings about missing source bindings."""
    return [
        line
        for line in stderr.splitlines()
        if line.startswith("WARNING:orcapod.pipeline.job:") and "job.bind" in line
    ]


@pytest.mark.parametrize("loader", ["repository", "file"])
@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_load_only_reports_unbound_branches_and_runs_after_bind(
    published: Path, loader: str, orchestrator: str
) -> None:
    """Read the persisted graph and results without the original pods or sources."""
    warnings = _binding_warnings(
        _run_subprocess("read", str(published), loader, orchestrator)
    )
    assert len(warnings) == 2
    assert all(
        name in warnings[0] for name in ("readings", "other", "direct", "projected")
    )
    assert "other" in warnings[1] and "independent" in warnings[1]
    assert "'readings'" not in warnings[1]
    assert all("node.as_source()" not in warning for warning in warnings)


@pytest.mark.parametrize("loader", ["repository", "file"])
def test_load_only_reports_job_backed_source_and_runs_after_bind(
    published: Path, loader: str
) -> None:
    """Report a missing stored-result binding and let a fresh reader restore it."""
    (warning,) = _binding_warnings(
        _run_subprocess("read-derived", str(published), loader)
    )
    assert all(
        word in warning for word in ("stored_readings", "selected", "node.as_source()")
    )
    assert str(published) not in warning


def _verify_loaded_run(root: Path, loader: str, orchestrator: str) -> None:
    """Assert staleness, skipped work, and restored rows in the loading process."""
    db = DeltaTableDatabase(str(root / "store"))

    def load() -> PipelineJob:
        """Load the completed snapshot through the selected entry point."""
        if loader == "repository":
            return PipelineRepository(db).load(JOB_NAME, database=db)
        return PipelineJob.load(root / f"{JOB_NAME}.json", database=db)

    job = load()

    def run() -> RunSummary:
        """Run using the selected orchestrator."""
        if orchestrator == "async":
            return asyncio.run(job.run_async(load_only=True))
        return job.run(load_only=True)

    for label in ("direct", "calculated", "projected", "independent"):
        node = job.nodes[label]
        assert isinstance(node, (FunctionJobNode, OperatorJobNode))
        assert node.is_stale and not node.holds_current_run(load_only=True)
        assert node.as_polars_df().height == 0

    skipped = run()
    assert skipped.ran_nothing
    assert "every node holds a current run" not in repr(skipped)
    assert set(skipped.unbound_sources) == {"readings", "other"}
    assert set(skipped.skipped_nodes) == {
        "direct",
        "calculated",
        "projected",
        "independent",
    }
    html = skipped._repr_html_()  # pyright: ignore[reportPrivateUsage]  # notebook display
    assert "every node holds a current run" not in html
    assert all(name in html for name in ("readings", "other", "direct", "projected"))

    job.bind(sources={"readings": _source("readings")})
    partial = run()
    assert not partial.ran_nothing
    assert partial.unbound_sources == ("other",)
    assert partial.skipped_nodes == ("independent",)
    assert partial.nodes["calculated"].reused == 2
    direct = _operator(job, "direct")
    projected = _operator(job, "projected")
    independent = _operator(job, "independent")
    direct_rows = direct.as_polars_df().select("site", "day", "x", "y").sort("site")
    assert direct_rows.rows() == [
        ("a", 1, 3, 8),
        ("b", 2, 4, 9),
    ]
    expected = [("a", 1, 11, 5), ("b", 2, 13, 5)]
    projection = ["site", "day", "total", "difference"]
    assert projected.as_polars_df().select(projection).sort("site").rows() == expected
    assert independent.as_polars_df().height == 0

    job.bind(sources={"other": _source("other")})
    complete = run()
    assert not complete.ran_nothing
    assert complete.unbound_sources == complete.skipped_nodes == ()
    assert independent.as_polars_df().height == 2

    single = load()
    single.bind(sources={"readings": _source("readings")})
    projected = _operator(single, "projected")
    assert projected.is_stale
    _ = projected.run(load_only=True)
    assert projected.as_polars_df().select(projection).sort("site").rows() == expected
    assert projected.holds_current_run(load_only=True)


def _verify_derived_run(root: Path, loader: str) -> None:
    """Restore an external stored-result binding without running its upstream job."""
    db = DeltaTableDatabase(str(root / "store"))
    if loader == "repository":
        job = PipelineRepository(db).load(DERIVED_JOB_NAME, database=db)
    else:
        job = PipelineJob.load(root / f"{DERIVED_JOB_NAME}.json", database=db)
    selected = _operator(job, "selected")
    assert selected.is_stale and selected.as_polars_df().height == 0
    skipped = job.run(load_only=True)
    assert skipped.ran_nothing
    assert skipped.unbound_sources == ("stored_readings",)
    assert skipped.skipped_nodes == ("selected",)
    assert "node.as_source()" in repr(skipped)

    upstream = PipelineJob.load(root / f"{JOB_NAME}.json", database=db)
    job.bind(sources={"stored_readings": _stored_source(upstream)})
    complete = job.run(load_only=True)
    assert not complete.ran_nothing
    assert complete.unbound_sources == complete.skipped_nodes == ()
    assert selected.as_polars_df().select("site", "day", "total", "difference").sort(
        "site"
    ).rows() == [("a", 1, 11, 5), ("b", 2, 13, 5)]


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    purpose, root_arg, *options = sys.argv[1:]
    root = Path(root_arg)
    if purpose == "write":
        _write_jobs(root)
    elif purpose == "read-derived":
        _verify_derived_run(root, options[0])
    else:
        _verify_loaded_run(root, options[0], options[1])
