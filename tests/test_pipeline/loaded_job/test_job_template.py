"""Pipeline job templates carry definitions and inputs into a fresh run."""

import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource


def _process(root: Path, script: str, *args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", script, *args],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


_PODS = """\
from pathlib import Path
from orcapod import function_pod

@function_pod(output_keys="values")
def expand(x: int) -> list[int]:
    with Path("calls").open("a") as log:
        log.write("expand\\n")
    return [x, x * 2]

@function_pod(output_keys="total")
def total(values: int, offset: int) -> int:
    with Path("calls").open("a") as log:
        log.write("total\\n")
    return values + offset

@function_pod(output_keys="scaled")
def scale(total: int) -> int:
    return total * 10
"""

_WRITE = """\
import json
import sys
from pathlib import Path

from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase
from orcapod.operators import Explode, Join
from orcapod.sources import CSVSource
from template_pods import expand, scale, total

for filename, rows in [("values", "id,x\\n1,2\\n"), ("offsets", "id,offset\\n1,5\\n")]:
    Path(filename + ".csv").write_text(rows)
def source(name):
    return CSVSource(str(Path(name + ".csv").resolve()), source_id=name,
                     tag_columns=["id"], tag_only_columns=True)

job = PipelineJob("publisher", database=DeltaTableDatabase("publisher-records"),
                  result_database=DeltaTableDatabase("publisher-results"))
with job:
    expanded = expand.pod(source("values"), label="expand")
    exploded = Explode("values", index_tag="index")(expanded, label="explode")
    joined = Join()(exploded, source("offsets"), label="join")
    total.pod(joined, label="total")
job.run()
assert sorted(job.nodes["total"].as_table()["total"].to_pylist()) == [7, 9]
job.save("template.json")
repo = PipelineRepository(DeltaTableDatabase("repository"))
publication = repo.publish(job, name=("examples", "totals"))
assert publication.version == 1
Path("hashes.json").write_text(json.dumps({
    label: [node.node_hash().to_string(), node.pipeline_hash().to_string()]
    for label, node in job.nodes.items()
}))
if sys.argv[1:] == ["pinned"]:
    with job:
        scale.pod(job.nodes["total"], label="newer-version-only")
    assert repo.publish(job, name=publication.name).version == 2
Path("calls").unlink()
"""

_READ = """\
import json
import sys
from pathlib import Path
from unittest.mock import patch

from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase
from template_pods import scale

repo = PipelineRepository(DeltaTableDatabase("repository"))
database = DeltaTableDatabase("reader-records")
job = PipelineJob("fresh-totals", database=database)
forbidden = {Path("publisher-records").resolve(), Path("publisher-results").resolve()}
access = []
init = DeltaTableDatabase.__init__
table_uri = DeltaTableDatabase._get_table_uri
add_records = DeltaTableDatabase.add_records

def guard(root, method):
    if Path(root).resolve() in forbidden:
        access.append(method)
        raise AssertionError(f"accessed publication storage via {method}")

def checked_init(self, base_path, *args, **kwargs):
    guard(base_path, "open")
    return init(self, base_path, *args, **kwargs)

def checked_table_uri(self, *args, **kwargs):
    guard(self.storage_location, "resolve table")
    return table_uri(self, *args, **kwargs)

def checked_add(self, *args, **kwargs):
    guard(self.storage_location, "write")
    return add_records(self, *args, **kwargs)

with (patch.object(DeltaTableDatabase, "__init__", checked_init),
      patch.object(DeltaTableDatabase, "_get_table_uri", checked_table_uri),
      patch.object(DeltaTableDatabase, "add_records", checked_add)):
    mode = sys.argv[1]
    if mode == "path":
        path = Path("template.json")
        document = json.loads(path.read_text())
        document["bindings"]["result_database"] = {"type": "unknown"}
        document["run"] = {"status": "complete", "run_id": "publisher-run"}
        path.write_text(json.dumps(document))
        job.add_from_template(path)
    elif mode == "latest":
        job.add_from_template(repo, ("examples", "totals"))
    else:
        job.add_from_template(repo, ("examples", "totals"), ver=1)

    assert job.name == job.pipeline.name == ("fresh-totals",)
    assert job.database is database and job.result_database is None
    assert job.last_run is None
    assert sorted(job.sources) == ["offsets", "values"]
    assert {label: [node.node_hash().to_string(), node.pipeline_hash().to_string()]
            for label, node in job.nodes.items()} == json.loads(Path("hashes.json").read_text())
    job.save("pending.json")
    pending = json.loads(Path("pending.json").read_text())
    assert pending["run"]["status"] == "pending" and pending["run"]["run_id"] is None
    assert pending["bindings"]["result_database"] is None
    summary = job.run()
    assert summary.nodes["expand"].computed == 1 and summary.nodes["total"].computed == 2
    assert sorted(job.nodes["total"].as_table()["total"].to_pylist()) == [7, 9]
    assert len(database.at("fresh-totals", "_result").list_table_paths()) == 2
    assert sorted(Path("calls").read_text().splitlines()) == ["expand", "total", "total"]

    with job:
        scale.pod(job.nodes["total"], label="scale")
    job.run()
    assert sorted(job.nodes["scale"].as_table()["scaled"].to_pylist()) == [70, 90]
    for label, (node_hash, pipeline_hash) in json.loads(Path("hashes.json").read_text()).items():
        assert job.nodes[label].node_hash().to_string() == node_hash
        assert job.nodes[label].pipeline_hash().to_string() == pipeline_hash
    job.save("reader.json")
    restored = PipelineJob.load("reader.json")
    assert restored.name == job.name
    assert sorted(restored.nodes) == sorted(job.nodes)
    assert sorted(restored.nodes["scale"].as_source().as_table()["scaled"].to_pylist()) == [70, 90]
    publication = repo.publish(restored)
    assert publication.name == job.name
    assert repo.list_versions(("examples", "totals"))[0].job_hash != publication.job_hash
assert not access, access
"""


@pytest.mark.parametrize("mode", ["latest", "pinned", "path"])
def test_pipeline_job_template_round_trip(tmp_path: Path, mode: str) -> None:
    _ = (tmp_path / "template_pods.py").write_text(_PODS)
    _process(tmp_path, _WRITE, mode)
    _process(tmp_path, _READ, mode)


@function_pod(output_keys="y")
def increment(x: int) -> int:
    return x + 1


@pytest.mark.parametrize("auto_compile", [True, False])
def test_template_refuses_existing_steps(auto_compile: bool) -> None:
    job = PipelineJob(database=InMemoryArrowDatabase(), auto_compile=auto_compile)
    source = DictSource(data=[{"x": 1}], tag_only_columns=True)
    with job:
        _ = increment.pod(source, label="existing")

    with pytest.raises(ValueError, match="existing.*fresh job"):
        job.add_from_template("unused.json")

    job.compile()
    assert "existing" in job.nodes


class _StoredInputUnboundError(AssertionError):
    """The saved input lacks a live reader for the upstream node."""


def test_template_reconnects_saved_job_result_source(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    _ = (tmp_path / "template_pods.py").write_text(_PODS)
    _process(
        tmp_path,
        _WRITE
        + """\
from template_pods import scale

consumer = PipelineJob("consumer", database=DeltaTableDatabase("consumer"))
results = job.nodes["total"].as_source(source_id="published_results")
with consumer:
    scale.pod(results, label="scale")
consumer.run()
consumer.save("consumer.json")
repo.publish(consumer, name="consumer-template")
""",
    )
    _process(
        tmp_path,
        """\
import json
from pathlib import Path

from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase

repo = PipelineRepository(DeltaTableDatabase("repository"))
job = PipelineJob("new-consumer", database=DeltaTableDatabase("new-consumer"))
job.add_from_template(repo, "consumer-template")
job.save("new-consumer.json")
Path("unbound.json").write_text(json.dumps(job.unbound_sources))
if not job.unbound_sources:
    job.run()
    assert sorted(job.nodes["scale"].as_table()["scaled"].to_pylist()) == [70, 90]
""",
    )

    def saved_sources(name: str) -> dict[str, dict[str, object]]:
        document = json.loads((tmp_path / name).read_text())
        return cast("dict[str, dict[str, object]]", document["bindings"]["sources"])

    sources = saved_sources("consumer.json")
    assert sources == saved_sources("new-consumer.json")
    config = sources["published_results"]
    legacy_fields = {
        "source_type",
        "tags_as_data",
        "record_id_columns",
        "source_name",
        "source_name_given",
        "source_version",
        "full_source_id",
        "content_hash",
        "pipeline_hash",
        "tag_schema",
        "data_schema",
        "nullable",
    }
    if config.keys() <= legacy_fields:
        cast(pytest.Item, request.node).add_marker(
            pytest.mark.xfail(
                strict=True,
                raises=_StoredInputUnboundError,
                reason="ITL-2072 adds saved job-result source references",
            )
        )
    if unbound := json.loads((tmp_path / "unbound.json").read_text()):
        raise _StoredInputUnboundError(unbound)
