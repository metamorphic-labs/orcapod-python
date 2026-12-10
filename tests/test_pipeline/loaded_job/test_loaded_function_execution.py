"""Saved jobs restore runnable functions and replay unavailable functions."""

import subprocess
import sys
from pathlib import Path

import pytest


def _process(root: Path, script: str, *args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", script, *args],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


_WRITE = """\
import sys
from pathlib import Path

from available import transform
from optional import other
from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import CSVSource

db = DeltaTableDatabase("store")
job = PipelineJob(name="saved", database=db)
steps = [("available", transform), ("optional", other)]
if sys.argv[1] == "reverse":
    steps.reverse()
with job:
    for name, fn in steps:
        path = Path(name + ".csv").resolve()
        path.write_text("id,x\\n1,10\\n")
        source = CSVSource(str(path), tag_columns=["id"], tag_only_columns=True,
                           source_id=name + "_input")
        fn.pod(source, label=name)
job.run()
job.save("job.json")
job.compiled_pipeline.save("pipeline.json")
repo = PipelineRepository(db)
repo.publish(job)
"""


_READ = """\
import asyncio
import sys
import warnings
from pathlib import Path

from orcapod import Pipeline, PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import FunctionRestorationWarning
from orcapod.pipeline.serialization import LoadStatus

loader, run_method, change = sys.argv[1:]
unavailable = change == "missing"
db = DeltaTableDatabase("store")
def load():
    if loader == "job":
        return PipelineJob.load("job.json", database=db)
    if loader == "repository":
        return PipelineRepository(db).load("saved", database=db)
    return Pipeline.load("pipeline.json")

with warnings.catch_warnings(record=True) as captured:
    warnings.simplefilter("always", FunctionRestorationWarning)
    loaded = load()
notices = [str(w.message) for w in captured if w.category is FunctionRestorationWarning]
assert loaded.nodes["available"].load_status is LoadStatus.FULL
if unavailable:
    assert loaded.nodes["optional"].load_status is LoadStatus.READ_ONLY
    assert len(notices) == 1, notices
    assert "optional.other" in notices[0], notices
else:
    assert notices == [], notices

if loader == "pipeline":
    from orcapod.sources import CSVSource

    bindings = {
        name + "_input": CSVSource(
            Path(name + ".csv").resolve(), tag_columns=["id"], tag_only_columns=True,
            source_id=name + "_input",
        )
        for name in ("available", "optional")
    }
    if unavailable:
        try:
            PipelineJob.from_pipeline(loaded, database=db, sources=bindings)
        except RuntimeError as exc:
            assert "optional.other" in str(exc), exc
            assert "PipelineJob.load" in str(exc), exc
        else:
            raise AssertionError("conversion should name the unavailable function")
        sys.exit(0)
    loaded = PipelineJob.from_pipeline(loaded, database=db, sources=bindings)

def run(*, load_only=False):
    if run_method == "async":
        return asyncio.run(loaded.run_async(load_only=load_only))
    return loaded.run(load_only=load_only)

log = Path("called")
log.unlink(missing_ok=True)
assert sorted(loaded.nodes["optional"].stored_source().as_table()["y"].to_pylist()) == [30]
run()
assert not log.exists()

with Path("available.csv").open("a") as stream:
    stream.write("2,20\\n")
if loader == "job" and run_method == "sync":
    replay = run(load_only=True)
    assert replay.nodes["available"].reused == 1
    assert replay.nodes["available"].not_stored == 1
    assert not log.exists()
if run_method == "node":
    loaded.nodes["available"].run()
else:
    run()
assert sorted(loaded.nodes["available"].as_table()["y"].to_pylist()) == [20, 40]
assert log.read_text() == "20\\n"
if change == "drift":
    with Path("optional.csv").open("a") as stream:
        stream.write("2,20\\n")
    run()
    assert sorted(loaded.nodes["optional"].as_table()["y"].to_pylist()) == [30, 80]
    assert loaded.nodes["optional"].producer.uri[2] == "v1"
if not unavailable:
    sys.exit(0)

assert sorted(loaded.nodes["optional"].as_table()["y"].to_pylist()) == [30]
loaded.save("saved-again.json")
with warnings.catch_warnings():
    warnings.simplefilter("ignore", FunctionRestorationWarning)
    again = PipelineJob.load("saved-again.json", database=db)
assert again.nodes["available"].load_status is LoadStatus.FULL
assert again.nodes["optional"].load_status is LoadStatus.READ_ONLY
assert sorted(again.nodes["optional"].stored_source().as_table()["y"].to_pylist()) == [30]
if run_method != "node":
    assert sorted(again.nodes["available"].stored_source().as_table()["y"].to_pylist()) == [20, 40]
assert again.run().nodes["available"].reused == 2
assert log.read_text() == "20\\n"
with Path("available.csv").open("a") as stream:
    stream.write("3,30\\n")
with Path("optional.csv").open("a") as stream:
    stream.write("2,20\\n")
try:
    if run_method == "node":
        loaded.nodes["optional"].run()
    else:
        run()
except RuntimeError as exc:
    assert "optional.other" in str(exc), exc
    assert "'optional'" in str(exc), exc
else:
    raise AssertionError("missing result should refuse the run")
assert log.read_text() == "20\\n"
run(load_only=True)
assert sorted(loaded.nodes["optional"].as_table()["y"].to_pylist()) == [30]
"""


@pytest.mark.parametrize(
    ("loader", "method", "order", "change"),
    [
        ("job", "sync", "forward", "missing"),
        ("job", "async", "reverse", "missing"),
        ("job", "node", "forward", "missing"),
        ("repository", "sync", "reverse", "missing"),
        ("repository", "sync", "forward", "drift"),
        ("pipeline", "sync", "forward", ""),
        ("pipeline", "sync", "reverse", "missing"),
        ("pipeline", "async", "forward", "missing"),
    ],
)
def test_saved_function_execution(
    tmp_path: Path, loader: str, method: str, order: str, change: str
) -> None:
    (tmp_path / "available.py").write_text(
        "from pathlib import Path\n"
        "from orcapod import function_pod\n"
        "@function_pod(output_keys='y')\n"
        + ("async " if method == "async" else "")
        + "def transform(x: int) -> int:\n"
        "    with Path('called').open('a') as log:\n"
        "        log.write(f'{x}\\n')\n"
        "    return 2 * x\n"
    )
    optional = tmp_path / "optional.py"
    original = (
        "from orcapod import function_pod\n"
        "@function_pod(output_keys='y', version='v1.0')\n"
        "def other(x: int) -> int:\n"
        "    return 3 * x\n"
    )
    optional.write_text(original)
    _process(tmp_path, _WRITE, order)
    if change == "missing":
        optional.unlink()
    elif change == "drift":
        optional.write_text(original.replace("v1.0", "v10.0").replace("3 * x", "4 * x"))
    _process(tmp_path, _READ, loader, method, change)


def test_loaded_job_computes_with_an_imported_function_pod(tmp_path: Path) -> None:
    """A module-level function pod can compute a new row after a full load."""
    _ = (tmp_path / "transform.py").write_text(
        """\
from orcapod.core.function_pod import side_effect_function_pod
from orcapod.invocation import InvocationContext

@side_effect_function_pod(output_keys="y")
def double(x: int, ctx: InvocationContext) -> int:
    return 2 * x
"""
    )
    _process(
        tmp_path,
        """\
from pathlib import Path

from orcapod import PipelineJob
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import CSVSource
from transform import double

path = Path("source.csv").resolve()
path.write_text("id,x\\n1,10\\n")
job = PipelineJob("saved", database=DeltaTableDatabase("store"))
with job:
    double(CSVSource(path, tag_columns=["id"], tag_only_columns=True), label="double")
job.run()
job.save("job.json")
""",
    )
    _process(
        tmp_path,
        """\
from pathlib import Path

from orcapod import PipelineJob
from orcapod.databases import DeltaTableDatabase
from orcapod.pipeline.serialization import LoadStatus

job = PipelineJob.load("job.json", database=DeltaTableDatabase("store"))
node = job.nodes["double"]
assert node.load_status is LoadStatus.FULL
with Path("source.csv").open("a") as source:
    source.write("2,20\\n")
assert job.run().nodes["double"].reused == 1
assert sorted(node.as_table()["y"].to_pylist()) == [20, 40]
""",
    )


@pytest.mark.parametrize("method", ["sync", "async"])
def test_missing_results_of_an_upstream_computation(
    tmp_path: Path, method: str
) -> None:
    (tmp_path / "upstream.py").write_text(
        "from orcapod import function_pod\n"
        "@function_pod(output_keys='y')\n"
        "def double(x: int) -> int:\n"
        "    return x * 2\n"
    )
    optional = tmp_path / "optional.py"
    optional.write_text(
        "from orcapod import function_pod\n"
        "@function_pod(output_keys='z')\n"
        "def other(y: int) -> int:\n"
        "    return y + 1\n"
    )
    _process(
        tmp_path,
        """\
from pathlib import Path

from orcapod import PipelineJob
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import CSVSource
from optional import other
from upstream import double

path = Path("source.csv").resolve()
path.write_text("id,x\\n1,10\\n")
job = PipelineJob("chain", database=DeltaTableDatabase("store"))
with job:
    rows = CSVSource(str(path), tag_columns=["id"], tag_only_columns=True)
    other.pod(double.pod(rows, label="upstream"), label="downstream")
job.run()
job.save("job.json")
""",
    )
    optional.unlink()
    _process(
        tmp_path,
        """\
import asyncio
import sys
from pathlib import Path

from orcapod import PipelineJob
from orcapod.databases import DeltaTableDatabase

db = DeltaTableDatabase("store")
job = PipelineJob.load("job.json", database=db)
assert sorted(job.nodes["downstream"].stored_source().as_table()["z"].to_pylist()) == [21]
with Path("source.csv").open("a") as stream:
    stream.write("2,20\\n")
try:
    if sys.argv[1] == "async":
        asyncio.run(job.run_async())
    else:
        job.run()
except RuntimeError as exc:
    assert "'downstream'" in str(exc) and "optional.other" in str(exc), exc
else:
    raise AssertionError("missing downstream result should refuse the run")
assert job.nodes["downstream"].as_table().num_rows == 0
summary = job.nodes["upstream"].run().as_table()
assert sorted(summary["y"].to_pylist()) == [20, 40]
assert job.nodes["upstream"].last_run.nodes["upstream"].reused == 2
""",
        method,
    )
