"""Fresh-process load-only runs identify branches skipped for unbound sources."""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators import Join, SelectDataColumns
from orcapod.core.streams.view import ViewStatus
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import RowFailuresWarning, UnboundSourceError
from orcapod.pipeline.node_run import unbound_slots
from orcapod.pipeline.run_summary import RunSummary
from orcapod.sources import ArrowTableSource, CSVSource, DerivedSource

JOB_NAME = "published_readings"
UPSTREAM_JOB_NAME = ("upstream", "readings")
DERIVED_JOB_NAME = "projected_readings"


def _source(name: str, data_columns: tuple[str, str] = ("x", "y")) -> ArrowTableSource:
    """Build the in-memory input to bind explicitly after loading."""
    return ArrowTableSource(
        pa.table(
            {
                "site": ["a", "b"],
                "day": [1, 2],
                data_columns[0]: [3, 4],
                data_columns[1]: [8, 9],
            }
        ),
        tag_columns=["site", "day"],
        tag_only_columns=True,
        source_id=name,
    )


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Create the saved jobs in a process separate from all readers."""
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

    upstream = PipelineJob(name=UPSTREAM_JOB_NAME, database=db)
    with upstream:
        _ = calculate.pod(_source("readings"), label="calculated")
    assert upstream.run().ok
    upstream.save(root / "upstream.json")

    for naming in ("plain", "default", "uri"):
        stored = _stored_source(upstream, root, naming)
        downstream = PipelineJob(name=f"{DERIVED_JOB_NAME}_{naming}", database=db)
        with downstream:
            _ = stored.select_data_columns(["total", "difference"], label="selected")
        assert downstream.run().ok
        assert _operator(downstream, "selected").as_table().num_rows == 2
        downstream.save(root / f"{DERIVED_JOB_NAME}_{naming}.json")
        _ = repository.publish(downstream)


def _stored_source(job: PipelineJob, root: Path, naming: str) -> DerivedSource:
    """Open a stored result with a plain name, an inherited name, or a URI."""
    node = job.nodes["calculated"]
    assert isinstance(node, FunctionJobNode)
    if naming == "default":
        return node.stored_source()
    if naming == "uri":
        return node.stored_source(source_id=(root / "stored_readings").as_uri())
    return node.stored_source(source_id="stored_readings")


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
        if " are unbound." in line and "job.bind" in line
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
    assert len(warnings) == 5
    assert all(
        name in warnings[0] for name in ("readings", "other", "direct", "projected")
    )
    assert "other" in warnings[1] and "independent" in warnings[1]
    assert "'readings'" not in warnings[1]
    assert all(
        "'readings'" in warning and "'other'" not in warning for warning in warnings[2:]
    )
    assert all("node.stored_source()" not in warning for warning in warnings)


@pytest.mark.parametrize("loader", ["repository", "file"])
@pytest.mark.parametrize("naming", ["plain", "default", "uri"])
def test_load_only_reports_job_backed_source_and_runs_after_bind(
    published: Path, loader: str, naming: str
) -> None:
    """Report a missing stored-result binding and let a fresh reader restore it."""
    stderr = _run_subprocess("read-derived", str(published), loader, naming)
    label = "'stored_readings'" if naming == "plain" else "#1"
    if naming == "default":
        assert "/".join(UPSTREAM_JOB_NAME) not in stderr
    elif naming == "uri":
        assert (published / "stored_readings").as_uri() not in stderr
    assert str(published) not in stderr
    # The saved binding names unavailable upstream tables, so it is not reconnected.
    unavailable = [
        line
        for line in stderr.splitlines()
        if "Could not reconstruct source" in line and "(derived)" in line
    ]
    assert len(unavailable) == 1
    assert f"source {label} (derived)" in unavailable[0]
    assert "upstream function result table is missing" in unavailable[0]
    warnings = _binding_warnings(stderr)
    assert len(warnings) == 2
    for warning in warnings:
        assert all(
            word in warning for word in (label, "selected", "node.stored_source()")
        )


@pytest.mark.parametrize("load_only", [False, True])
def test_targeted_live_run_after_unbinding(
    load_only: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """A targeted run reports all missing inputs even after a prior successful run."""
    job = PipelineJob(name="live_readings", database=InMemoryArrowDatabase())
    left = _source("left")
    right = _source("right", ("u", "v"))
    with job:
        _ = left.join(right, label="joined")
    joined = _operator(job, "joined")
    assert len(joined.run()) == 2
    for name in ("left", "right"):
        slot = job.nodes[name]
        assert isinstance(slot, SourceJobNode)
        slot.bound_source = None
        with pytest.raises(UnboundSourceError):
            _ = slot.run(load_only=load_only)
    caplog.clear()
    _assert_target_skipped(joined, {"left", "right"}, ("joined",), load_only=load_only)
    (warning,) = _binding_warnings(caplog.text)
    assert all(name in warning for name in ("left", "right", "joined"))
    job.bind(sources={"left": left, "right": right})
    assert len(joined.run(load_only=load_only)) == 2
    assert joined.last_run.unbound_sources == joined.last_run.skipped_nodes == ()


def test_unbound_stored_result_slot_stays_job_backed_through_compile() -> None:
    """An unbound slot that read stored results keeps its remedy after a compile.

    A compile rebuilds every slot as a copy; the copy of an unbound slot must keep
    that its missing binding read another job's stored results, and the slot copy
    for a blueprint keeps it too. Rebinding a plain source clears it.
    """
    db = InMemoryArrowDatabase()

    @function_pod(output_keys=("total", "difference"))
    def calculate(x: int | None, y: int | None) -> tuple[int, int]:
        """Produce two stored data columns."""
        assert x is not None and y is not None
        return x + y, y - x

    upstream = PipelineJob(name=UPSTREAM_JOB_NAME, database=db)
    with upstream:
        _ = calculate.pod(_source("readings"), label="calculated")
    assert upstream.run().ok
    node = upstream.nodes["calculated"]
    assert isinstance(node, FunctionJobNode)
    stored = node.stored_source(source_id="stored_readings")
    job = PipelineJob(name="downstream_readings", database=db)
    with job:
        _ = stored.select_data_columns(["total", "difference"], label="selected")
    slot = job.nodes["stored_readings"]
    assert isinstance(slot, SourceJobNode)
    slot.bound_source = None
    job.compile()

    compiled = job.nodes["stored_readings"]
    assert isinstance(compiled, SourceJobNode)
    summary = job.run(load_only=True)
    assert summary.job_backed_sources == ("stored_readings",)
    assert "node.stored_source()" in repr(summary)
    blueprint = SourceJobNode.from_stream(compiled.as_node())
    assert blueprint.bound_source is None
    assert [slot.job_backed for slot in unbound_slots([blueprint])] == [True]

    plain = ArrowTableSource(
        pa.table(
            {"site": ["a"], "day": [1], "total": [11], "difference": [5]},
            schema=pa.schema(
                [
                    pa.field("site", pa.large_string()),
                    pa.field("day", pa.int64()),
                    pa.field("total", pa.int64(), nullable=False),
                    pa.field("difference", pa.int64(), nullable=False),
                ]
            ),
        ),
        tag_columns=["site", "day"],
        tag_only_columns=True,
        source_id="stored_readings",
    )
    compiled.bound_source = plain
    compiled.bound_source = None
    job.compile()
    assert job.run(load_only=True).job_backed_sources == ()


@pytest.mark.parametrize("label", ["joined", "projected"])
def test_blocked_target_warns_about_failed_upstream_rows_and_keeps_commits(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, label: str
) -> None:
    """A blocked target reports both problems and keeps the successful upstream rows."""

    @function_pod(output_keys=("total", "difference"))
    def calculate(x: int | None, y: int | None) -> tuple[int, int]:
        """Produce two columns, failing on the second input row."""
        assert x is not None and y is not None
        if x == 4:
            raise ValueError("cannot calculate this row")
        return x + y, y - x

    @function_pod(output_keys="combined")
    def combine(total: int | None, u: int | None) -> int:
        """Require values from both branches of the join."""
        assert total is not None and u is not None
        return total + u

    store = str(tmp_path / "store")
    job = PipelineJob(name="partial_readings", database=DeltaTableDatabase(store))
    left = _source("left")
    with job:
        calculated = calculate.pod(left, label="calculated")
        joined = Join()(calculated, _source("right", ("u", "v")), label="joined")
        _ = combine.pod(joined, label="projected")
    missing = job.nodes["right"]
    assert isinstance(missing, SourceJobNode)
    missing.bound_source = None
    saved = tmp_path / "job.json"
    job.save(saved)
    target = job.nodes[label]
    assert isinstance(target, (FunctionJobNode, OperatorJobNode))

    with pytest.warns(RowFailuresWarning, match="calculated"):
        view = target.run()

    assert view.status == ViewStatus.UNAVAILABLE and len(view) == 0
    summary: RunSummary = target.last_run
    assert summary.unbound_sources == ("right",)
    assert summary.nodes["calculated"].failed == 1
    (warning,) = _binding_warnings(caplog.text)
    assert "right" in warning and label in warning

    reopened = PipelineJob.load(saved, database=DeltaTableDatabase(store))
    reopened.bind(sources={"left": left})
    upstream = reopened.nodes["calculated"]
    assert isinstance(upstream, FunctionJobNode)
    assert upstream.stored_source().as_table().select(
        ["total", "difference"]
    ).to_pylist() == [{"total": 11, "difference": 5}]


@pytest.mark.parametrize("loader", ["repository", "file"])
def test_unbound_csv_run_hides_location(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, loader: str
) -> None:
    """Report an unnamed file source without printing its absolute path."""
    path = tmp_path / "readings.csv"
    contents = "site,day,x,y\na,1,3,8\nb,2,4,9\n"
    _ = path.write_text(contents)

    def source() -> CSVSource:
        return CSVSource(path, tag_columns=["site", "day"], tag_only_columns=True)

    db = DeltaTableDatabase(str(tmp_path / "store"))
    job = PipelineJob(name="file_readings", database=db)
    with job:
        _ = source().select_data_columns(["x", "y"], label="selected")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)
    repository = PipelineRepository(db)
    _ = repository.publish(job)
    path.unlink()
    caplog.clear()
    with caplog.at_level(logging.INFO):
        if loader == "repository":
            loaded = repository.load("file_readings", database=db)
        else:
            loaded = PipelineJob.load(saved, database=db)
    assert "Could not reconstruct source #1" in caplog.text
    assert str(path) not in caplog.text
    assert loaded.unbound_sources == [str(path)]
    caplog.clear()
    summary = loaded.run(load_only=True)
    assert summary.unbound_sources == (str(path),)
    assert summary.skipped_nodes == ("selected",)
    (warning,) = _binding_warnings(caplog.text)
    assert str(path) not in warning and str(path) not in repr(summary)
    assert "selected" in warning and "slots #1" in warning
    selected = _operator(loaded, "selected")
    _assert_target_skipped(selected, {str(path)}, ("selected",))
    assert all(str(path) not in line for line in _binding_warnings(caplog.text))
    _ = path.write_text(contents)
    loaded.bind(sources={summary.unbound_sources[0]: source()})
    assert len(selected.run(load_only=True)) == 2


@pytest.mark.parametrize("loader", ["repository", "file"])
def test_unbound_in_memory_load_hides_location(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, loader: str
) -> None:
    """Log a safe label when an in-memory source has a URI as its name."""
    uri = (tmp_path / "readings").as_uri()
    db = DeltaTableDatabase(str(tmp_path / "store"))
    job = PipelineJob(name="memory_readings", database=db)
    with job:
        _ = _source(uri).select_data_columns(["x", "y"], label="selected")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)
    repository = PipelineRepository(db)
    _ = repository.publish(job)
    caplog.clear()
    with caplog.at_level(logging.INFO):
        if loader == "repository":
            loaded = repository.load("memory_readings", database=db)
        else:
            loaded = PipelineJob.load(saved, database=db)
    assert uri not in caplog.text
    assert "Source #1" in caplog.text and "job.unbound_sources" in caplog.text
    assert loaded.unbound_sources == [uri]


@pytest.mark.parametrize("route", ["recompile", "blueprint"])
def test_copied_unbound_slot_hides_default_filename(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    route: str,
) -> None:
    """Copying a slot keeps the automatic name hidden in run reports."""
    monkeypatch.chdir(tmp_path)
    filename = "readings.csv"
    _ = Path(filename).write_text("x,y\n3,8\n4,9\n")
    db = InMemoryArrowDatabase()
    with PipelineJob(database=db) as job:
        _ = CSVSource(filename).select_data_columns(["x"], label="selected")
    slot = job.nodes[filename]
    assert isinstance(slot, SourceJobNode)
    slot.bound_source = None

    with caplog.at_level(logging.WARNING):
        before = job.run(load_only=True)
        (warning,) = _binding_warnings(caplog.text)
        assert "slots #1 are unbound" in warning
        assert filename not in repr(before)
        caplog.clear()

        if route == "recompile":
            job.compile()
        else:
            job = PipelineJob.from_pipeline(job.as_pipeline(), database=db)

        # A recompile keeps the slot (ITL-2122); a new job copies it.
        assert (job.nodes[filename] is slot) == (route == "recompile")
        summary = job.run(load_only=True)
    assert summary.unbound_sources == (filename,)
    (warning,) = _binding_warnings(caplog.text)
    assert "slots #1 are unbound" in warning
    assert filename not in warning and filename not in repr(summary)


@pytest.mark.parametrize("loader", ["repository", "file"])
def test_targeted_run_preserves_saved_source_slot_numbers(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, loader: str
) -> None:
    """A target on one branch uses the slot number assigned by the loader."""
    path = tmp_path / "readings.csv"
    contents = "site,day,x,y\na,1,3,8\nb,2,4,9\n"
    _ = path.write_text(contents)
    uri = (tmp_path / "readings").as_uri()
    db = DeltaTableDatabase(str(tmp_path / "store"))
    job = PipelineJob(name="numbered_sources", database=db)
    with job:
        _ = _source(uri).select_data_columns(["x", "y"], label="from_memory")
        csv = CSVSource(path, tag_columns=["site", "day"], tag_only_columns=True)
        _ = csv.select_data_columns(["x", "y"], label="from_csv")
    assert job.run().ok
    saved = tmp_path / "job.json"
    job.save(saved)
    repository = PipelineRepository(db)
    _ = repository.publish(job)
    path.unlink()

    caplog.clear()
    with caplog.at_level(logging.INFO):
        if loader == "repository":
            loaded = repository.load("numbered_sources", database=db)
        else:
            loaded = PipelineJob.load(saved, database=db)
    assert "Could not reconstruct source #1" in caplog.text
    assert "Source #2" in caplog.text

    caplog.clear()
    target = _operator(loaded, "from_memory")
    _assert_target_skipped(target, {uri}, ("from_memory",))
    (target_warning,) = _binding_warnings(caplog.text)
    assert "slots #2 are unbound" in target_warning

    _ = path.write_text(contents)
    loaded.bind(
        sources={
            str(path): CSVSource(
                path, tag_columns=["site", "day"], tag_only_columns=True
            )
        }
    )
    caplog.clear()
    summary = loaded.run(load_only=True)
    assert summary.unbound_sources == (uri,)
    (job_warning,) = _binding_warnings(caplog.text)
    assert "slots #2 are unbound" in job_warning


@pytest.mark.parametrize("loader", ["repository", "file"])
def test_slot_numbers_include_slots_without_saved_bindings(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    loader: str,
) -> None:
    """A binding-less slot sorts before the slot reported by the loader."""
    monkeypatch.chdir(tmp_path)
    path = Path("z")
    _ = path.write_text("site,day,x,y\na,1,3,8\nb,2,4,9\n")
    csv = CSVSource(path, tag_columns=["site", "day"], tag_only_columns=True)
    db = InMemoryArrowDatabase()
    job = PipelineJob(name="partially_bound", database=db)
    with job:
        _ = csv.select_data_columns(["x", "y"], label="from_csv")
        _ = _source("a").select_data_columns(["x", "y"], label="from_memory")
    slot = job.nodes["a"]
    assert isinstance(slot, SourceJobNode)
    slot.bound_source = None
    assert job.run().unbound_sources == ("a",)
    saved = tmp_path / "job.json"
    job.save(saved)
    assert set(json.loads(saved.read_text())["bindings"]["sources"]) == {"z"}
    repository = PipelineRepository(db)
    _ = repository.publish(job)
    path.unlink()

    caplog.clear()
    if loader == "repository":
        loaded = repository.load("partially_bound", database=db)
    else:
        loaded = PipelineJob.load(saved, database=db)
    load_message = caplog.text

    caplog.clear()
    _assert_target_skipped(_operator(loaded, "from_csv"), {"z"}, ("from_csv",))
    (target_warning,) = _binding_warnings(caplog.text)

    caplog.clear()
    summary = loaded.run(load_only=True)
    assert set(summary.unbound_sources) == {"a", "z"}
    (job_warning,) = _binding_warnings(caplog.text)

    assert "Could not reconstruct source #2 " in load_message
    assert "slots #2 are unbound" in target_warning
    assert "#2" in job_warning and "#1" not in job_warning


def _assert_target_skipped(
    node: OperatorJobNode | FunctionJobNode,
    slots: set[str],
    skipped_nodes: tuple[str, ...],
    *,
    load_only: bool = True,
    job_backed_sources: tuple[str, ...] = (),
) -> None:
    """A blocked target returns an empty view and records the missing bindings."""
    view = node.run(load_only=load_only)
    assert len(view) == 0 and view.status == ViewStatus.UNAVAILABLE
    summary = node.last_run
    assert summary.target == node.label and summary.ran_nothing
    assert set(summary.unbound_sources) == slots
    assert summary.skipped_nodes == skipped_nodes
    assert summary.job_backed_sources == job_backed_sources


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
    for label, skipped_nodes in (
        ("direct", ("direct",)),
        ("calculated", ("calculated",)),
        ("projected", ("calculated", "projected")),
    ):
        node = single.nodes[label]
        assert isinstance(node, (FunctionJobNode, OperatorJobNode))
        _assert_target_skipped(node, {"readings"}, skipped_nodes)
    single.bind(sources={"readings": _source("readings")})
    projected = _operator(single, "projected")
    assert projected.is_stale
    _ = projected.run(load_only=True)
    assert projected.as_polars_df().select(projection).sort("site").rows() == expected
    assert projected.holds_current_run(load_only=True)


def _verify_derived_run(root: Path, loader: str, naming: str) -> None:
    """Restore an external stored-result binding without running its upstream job."""
    db = DeltaTableDatabase(str(root / "store"))
    name = f"{DERIVED_JOB_NAME}_{naming}"

    def load() -> PipelineJob:
        if loader == "repository":
            return PipelineRepository(db).load(name, database=db)
        return PipelineJob.load(root / f"{name}.json", database=db)

    upstream = PipelineJob.load(root / "upstream.json", database=db)
    upstream.bind(sources={"readings": _source("readings")})
    stored = _stored_source(upstream, root, naming)
    # A default stored-result binding takes its origin node's label as its slot name.
    slot = stored.default_slot_name or stored.source_name

    # With the upstream tables available the saved binding reconnects (ITL-2072).
    reconnected = load()
    assert reconnected.unbound_sources == []
    assert reconnected.sources[slot].content_hash() == stored.content_hash()

    # Without them the slot stays unbound and the load-only run reports it.
    upstream_tables = root / "store" / UPSTREAM_JOB_NAME[0]
    moved = root / "upstream_tables_moved"
    shutil.move(upstream_tables, moved)
    try:
        job = load()
    finally:
        shutil.move(moved, upstream_tables)
    assert job.unbound_sources == [slot]
    selected = _operator(job, "selected")
    assert selected.is_stale and selected.as_polars_df().height == 0
    skipped = job.run(load_only=True)
    assert skipped.ran_nothing
    assert skipped.unbound_sources == skipped.job_backed_sources == (slot,)
    assert skipped.skipped_nodes == ("selected",)
    assert "node.stored_source()" in repr(skipped)
    _assert_target_skipped(
        selected,
        {slot},
        ("selected",),
        job_backed_sources=(slot,),
    )

    job.bind(sources={skipped.unbound_sources[0]: stored})
    _ = selected.run(load_only=True)
    complete = selected.last_run
    assert not complete.ran_nothing
    assert complete.unbound_sources == complete.skipped_nodes == ()
    assert selected.as_polars_df().select("site", "day", "total", "difference").sort(
        "site"
    ).rows() == [("a", 1, 11, 5), ("b", 2, 13, 5)]


if __name__ == "__main__":
    logging.basicConfig()
    logging.getLogger("orcapod.pipeline.job").setLevel(logging.INFO)
    purpose, root_arg, *options = sys.argv[1:]
    root = Path(root_arg)
    if purpose == "write":
        _write_jobs(root)
    elif purpose == "read-derived":
        _verify_derived_run(root, options[0], options[1])
    else:
        _verify_loaded_run(root, options[0], options[1])
