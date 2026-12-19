"""Pipeline job templates carry definitions and inputs into a fresh run."""

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.core.nodes import SourceJobNode, SourceNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.operators import Join, MergeJoin, SelectDataColumns, SemiJoin
from orcapod.sources import CachedSource, CSVSource
from orcapod.types import Schema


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
from orcapod.sources import CachedSource, CSVSource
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
import asyncio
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
    summary = asyncio.run(job.run_async()) if mode == "pinned" else job.run()
    assert summary.nodes["expand"].computed == 1 and summary.nodes["total"].computed == 2
    assert sorted(job.nodes["total"].as_table()["total"].to_pylist()) == [7, 9]
    assert len(database.at("fresh-totals", "_result").list_table_paths()) == 2
    assert sorted(Path("calls").read_text().splitlines()) == ["expand", "total", "total"]

    with job:
        scale.pod(job.nodes["total"], label="scale")
    if mode == "pinned":
        asyncio.run(job.run_async())
    else:
        job.run()
    assert sorted(job.nodes["scale"].as_table()["scaled"].to_pylist()) == [70, 90]
    for label, (node_hash, pipeline_hash) in json.loads(Path("hashes.json").read_text()).items():
        assert job.nodes[label].node_hash().to_string() == node_hash
        assert job.nodes[label].pipeline_hash().to_string() == pipeline_hash
    job.save("reader.json")
    restored = PipelineJob.load("reader.json")
    assert restored.name == job.name
    assert sorted(restored.nodes) == sorted(job.nodes)
    assert sorted(restored.nodes["scale"].stored_source().as_table()["scaled"].to_pylist()) == [70, 90]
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


@function_pod(output_keys="z")
def double(x: int) -> int:
    return x * 2


def _csv(path: Path, name: str, value: int) -> CSVSource:
    _ = path.write_text(f"id,x\n1,{value}\n")
    return CSVSource(path, source_id=name, tag_columns=["id"], tag_only_columns=True)


def _named_template(tmp_path: Path, source: CSVSource, name: str = "imported") -> Path:
    with Pipeline("publisher") as blueprint:
        _ = increment.pod(SourceNode.from_stream(source, name=name), label="compute")
    publication = PipelineJob.from_pipeline(blueprint, sources={name: source})
    path = tmp_path / "source-template.json"
    publication.save(path)
    return path


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_add_template_beside_existing_steps(tmp_path: Path, asynchronous: bool) -> None:
    shared = _csv(tmp_path / "shared.csv", "shared", 3)
    template_path = _named_template(tmp_path, shared)
    db = DeltaTableDatabase(tmp_path / "destination")
    with Pipeline("recipient") as blueprint:
        _ = double.pod(SourceNode.from_stream(shared, name="existing"), label="compute")
        _ = double.pod(
            SourceNode(
                name="unrelated",
                tag_schema=Schema({"id": int}),
                data_schema=Schema({"x": int}),
            ),
            label="compute_2",
        )
    unrelated = _csv(tmp_path / "other.csv", "other", 8)
    job = PipelineJob.from_pipeline(
        blueprint, database=db, sources={"existing": shared, "unrelated": unrelated}
    )
    existing = job.nodes["compute"]

    labels = job.add_from_template(template_path)
    assert labels == {"imported": "imported", "compute": "compute_3"}
    assert job.nodes["compute"] is existing
    assert job.sources["existing"] is job.sources["imported"] is shared

    def check_results(target: PipelineJob) -> None:
        if asynchronous:
            _ = asyncio.run(target.run_async())
        else:
            _ = target.run()
        assert target.nodes["compute"].as_table()["z"].to_pylist() == [6]
        assert target.nodes["compute_2"].as_table()["z"].to_pylist() == [16]
        assert target.nodes["compute_3"].as_table()["y"].to_pylist() == [4]

    check_results(job)
    before = job.nodes
    assert job.add_from_template(template_path) == labels
    assert all(node is job.nodes[label] for label, node in before.items())
    check_results(job)
    saved = tmp_path / "combined.json"
    job.save(saved)
    reloaded = PipelineJob.load(saved)
    assert reloaded.sources["existing"] is reloaded.sources["imported"]
    check_results(reloaded)


def test_template_checks_all_source_slot_collisions_before_adding(
    tmp_path: Path,
) -> None:
    with Pipeline("publisher") as blueprint:
        for name in ("left", "right"):
            _ = increment.pod(
                SourceNode(
                    name=name,
                    tag_schema=Schema({"id": int}),
                    data_schema=Schema({"x": int}),
                ),
                label=f"new_{name}",
            )
    template = PipelineJob.from_pipeline(
        blueprint,
        sources={
            name: _csv(tmp_path / f"new-{name}.csv", f"new_{name}", 3)
            for name in ("left", "right")
        },
    )
    path = tmp_path / "collisions.json"
    template.save(path)

    job = PipelineJob(database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        for name in ("left", "right"):
            _ = double.pod(
                _csv(tmp_path / f"old-{name}.csv", name, 1), label=f"old_{name}"
            )

    with pytest.raises(ValueError, match="slot 'left' already.*slot 'right' already"):
        job.add_from_template(path)

    assert job.nodes == {}
    job.compile()
    assert set(job.nodes) == {"left", "right", "old_left", "old_right"}


@pytest.mark.parametrize(
    "distinct_slots", [False, True], ids=["same-slot", "two-slots"]
)
@pytest.mark.parametrize("reverse", [False, True])
def test_template_refuses_equal_source_hashes_with_different_configs(
    tmp_path: Path, distinct_slots: bool, reverse: bool
) -> None:
    first = _csv(tmp_path / "first.csv", "shared", 2)
    second = _csv(tmp_path / "second.csv", "shared", 3)
    assert first.content_hash() == second.content_hash()
    receiving_slot = "rows"
    imported_slot = "other_rows" if distinct_slots else receiving_slot
    ordered = (second, first) if reverse else (first, second)
    with Pipeline("receiving") as blueprint:
        first_slot = SourceNode.from_stream(ordered[0], name=receiving_slot)
        _ = increment.pod(first_slot, label="existing")
    job = PipelineJob.from_pipeline(
        blueprint,
        database=InMemoryArrowDatabase(),
        sources={receiving_slot: ordered[0]},
    )
    with Pipeline("publisher") as blueprint:
        _ = double.pod(
            SourceNode.from_stream(ordered[1], name=imported_slot), label="new"
        )
    template = PipelineJob.from_pipeline(blueprint, sources={imported_slot: ordered[1]})
    path = tmp_path / "template.json"
    template.save(path)
    before = job.nodes

    with pytest.raises(
        InconsistentSourceError, match=rf"slot '{imported_slot}'.*configuration"
    ):
        _ = job.add_from_template(path)

    assert job.nodes == before
    assert job.sources[receiving_slot] is ordered[0]
    _ = job.run()
    assert job.nodes["existing"].as_table()["y"].to_pylist() == [4 if reverse else 3]


@pytest.mark.parametrize("missing", [(0,), (0, 1)], ids=["one-missing", "both-missing"])
@pytest.mark.parametrize("reverse", [False, True])
def test_template_compares_unresolved_source_assignments(
    tmp_path: Path, missing: tuple[int, ...], reverse: bool
) -> None:
    files = (tmp_path / "first.csv", tmp_path / "second.csv")
    sources = tuple(_csv(file, "shared", index + 2) for index, file in enumerate(files))
    assert sources[0].content_hash() == sources[1].content_hash()
    first = _named_template(tmp_path, sources[0], "first_slot")
    first = first.rename(tmp_path / "first.json")
    second = _named_template(tmp_path, sources[1], "second_slot")
    for index in missing:
        files[index].unlink()

    target = PipelineJob("recipient", database=InMemoryArrowDatabase())
    initial, conflicting = (second, first) if reverse else (first, second)
    label = "first_slot" if reverse else "second_slot"
    _ = target.add_from_template(initial)
    saved = tmp_path / "saved.json"
    target.save(saved)
    before = saved.read_bytes()

    with pytest.raises(
        InconsistentSourceError, match=rf"slot '{label}'.*configuration"
    ):
        _ = target.add_from_template(conflicting)

    target.save(saved)
    assert saved.read_bytes() == before


def test_template_resave_keeps_unresolved_slot_with_same_config_as_live_slot(
    tmp_path: Path,
) -> None:
    file = tmp_path / "shared.csv"
    source = _csv(file, "shared", 2)
    first = _named_template(tmp_path, source, "first_slot")
    first = first.rename(tmp_path / "first.json")
    second = _named_template(tmp_path, source, "second_slot")
    held = file.rename(tmp_path / "held.csv")
    target = PipelineJob("recipient", database=InMemoryArrowDatabase())
    _ = target.add_from_template(first)
    assert target.unbound_sources == ["first_slot"]
    _ = held.rename(file)
    _ = target.add_from_template(second)
    assert target.unbound_sources == ["first_slot"]
    saved = tmp_path / "saved.json"
    target.save(saved)

    loaded = PipelineJob.load(saved)
    assert set(loaded.sources) == {"first_slot", "second_slot"}
    assert loaded.sources["first_slot"] is loaded.sources["second_slot"]


def _csv_with_schema_metadata(path: Path) -> CSVSource:
    _ = path.write_text("id,x\n1,2\n")
    return CSVSource(
        path,
        source_id="existing",
        tag_columns=["id"],
        tag_only_columns=True,
        schema=pa.schema(
            [pa.field(name, pa.int64(), nullable=False) for name in ("id", "x")],
            metadata={b"note": b"fixture"},
        ),
    )


def test_template_import_does_not_serialize_unrelated_live_source(
    tmp_path: Path,
) -> None:
    existing = _csv_with_schema_metadata(tmp_path / "existing.csv")
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(existing, label="retained")
    _ = job.run()
    retained = job.nodes["retained"]
    incoming = _csv(tmp_path / "incoming.csv", "incoming", 8)
    path = _named_template(tmp_path, incoming)

    assert job.add_from_template(path) == {"imported": "imported", "compute": "compute"}
    assert job.nodes["retained"] is retained
    _ = job.run()
    assert retained.as_table()["z"].to_pylist() == [4]
    assert job.nodes["compute"].as_table()["y"].to_pylist() == [9]


def test_template_refuses_comparison_with_unserializable_candidate(
    tmp_path: Path,
) -> None:
    existing = _csv_with_schema_metadata(tmp_path / "existing.csv")
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(existing, label="retained")
    incoming = _csv(tmp_path / "incoming.csv", "incoming", 8)
    path = _named_template(tmp_path, incoming, name="existing")
    retained = job.nodes

    with pytest.raises(
        InconsistentSourceError, match=r"slot 'existing'.*metadata cannot be saved"
    ):
        _ = job.add_from_template(path)

    assert job.nodes == retained


@pytest.mark.parametrize("reverse", [False, True])
def test_template_refuses_distinct_keys_for_same_source_id_when_a_file_is_missing(
    tmp_path: Path,
    reverse: bool,
) -> None:
    files = (tmp_path / "first.csv", tmp_path / "second.csv")
    sources = []
    for file, key in zip(files, ("id", "x"), strict=True):
        _ = file.write_text("id,x\n1,2\n")
        sources.append(
            CSVSource(
                file,
                source_id="shared",
                tag_columns=["id"],
                tag_only_columns=True,
                record_id_columns=key,
            )
        )
    assert sources[0].content_hash() != sources[1].content_hash()
    first = _named_template(tmp_path, sources[0], "first_slot")
    first = first.rename(tmp_path / "first.json")
    second = _named_template(tmp_path, sources[1], "second_slot")
    files[0].unlink()
    initial, conflicting = (second, first) if reverse else (first, second)
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    _ = job.add_from_template(initial)
    snapshot = tmp_path / "snapshot.json"
    job.save(snapshot)
    before = snapshot.read_bytes()

    with pytest.raises(
        InconsistentSourceError, match=r"shared.*different key columns"
    ) as error:
        _ = job.add_from_template(conflicting)

    assert "first_slot" in str(error.value) and "second_slot" in str(error.value)
    job.save(snapshot)
    assert snapshot.read_bytes() == before


@function_pod(output_keys="squared")
def square(x: int) -> int:
    return x * x


@function_pod(output_keys="decremented")
def decrement(x: int) -> int:
    return x - 1


@pytest.mark.parametrize("reverse_existing", [False, True])
@pytest.mark.parametrize("reverse_template", [False, True])
def test_template_suffix_skips_only_labels_that_are_kept(
    tmp_path: Path, reverse_existing: bool, reverse_template: bool
) -> None:
    source = _csv(tmp_path / "shared.csv", "rows", 3)
    existing_steps = [(double, "step"), (increment, "other")]
    template_steps = [
        (square, "step"),
        (decrement, "other"),
        (increment, "step_2"),
        (double, "other_2"),
    ]
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        for pod, label in (
            reversed(existing_steps) if reverse_existing else existing_steps
        ):
            _ = pod.pod(source, label=label)
    template = PipelineJob("publisher")
    with template:
        for pod, label in (
            reversed(template_steps) if reverse_template else template_steps
        ):
            _ = pod.pod(source, label=label)
    path = tmp_path / "suffixes.json"
    template.save(path)

    labels = job.add_from_template(path)

    assert labels == {
        "rows": "rows",
        "step": "step_2",
        "other": "other_2",
        "step_2": "other",
        "other_2": "step",
    }
    assert set(job.nodes) == {"rows", "step", "other", "step_2", "other_2"}


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("operator", [False, True], ids=["function", "operator"])
def test_template_refuses_equal_step_hashes_with_different_saved_definitions(
    tmp_path: Path, reverse: bool, operator: bool
) -> None:
    source = _csv(tmp_path / "shared.csv", "shared", 3)
    if operator:
        template = PipelineJob("publisher")
        with template:
            _ = SelectDataColumns("x")(source, label="compute")
        path = tmp_path / "source-template.json"
        template.save(path)
    else:
        path = _named_template(tmp_path, source)
    document = json.loads(path.read_text())
    modified = tmp_path / "modified.json"
    descriptor = next(
        node
        for node in document["pipeline"]["nodes"].values()
        if node["label"] == "compute"
    )
    if not operator:
        descriptor["table_scope"] = "content_hash"
    descriptor["config"] = {"display": {"max_rows": 9}}
    _ = modified.write_text(json.dumps(document))
    first, second = (modified, path) if reverse else (path, modified)
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    _ = job.add_from_template(first)
    before = job.nodes

    fields = "config" if operator else "config.*table_scope"
    with pytest.raises(ValueError, match=rf"step 'compute'.*{fields}"):
        _ = job.add_from_template(second)

    assert job.nodes == before


def test_loaded_read_only_context_step_reuses_definition_from_same_file(
    tmp_path: Path,
) -> None:
    module = tmp_path / "context_transform.py"
    _ = module.write_text(
        "from orcapod import InvocationContext, function_pod\n"
        "@function_pod(output_keys='y', ctx_arg='ctx')\n"
        "def transform(x: int, ctx: InvocationContext) -> int:\n    return x + 1\n"
    )
    _process(
        tmp_path,
        """\
import json
from pathlib import Path

from context_transform import transform
from orcapod import PipelineJob
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import CachedSource, CSVSource

path = Path("source.csv").resolve()
path.write_text("id,x\\n1,3\\n")
source = CSVSource(path, source_id="rows", tag_columns=["id"], tag_only_columns=True)
job = PipelineJob("publisher", database=DeltaTableDatabase("stored"))
with job:
    transform.pod(source, label="compute")
job.run()
job.save("saved.json")
descriptors = json.loads(Path("saved.json").read_text())["pipeline"]["nodes"].values()
assert any("result_record_path" in node for node in descriptors)
""",
    )
    module.unlink()
    _process(
        tmp_path,
        """\
from pathlib import Path
import warnings

from orcapod import PipelineJob
from orcapod.errors import FunctionRestorationWarning

with warnings.catch_warnings(record=True) as captured:
    warnings.simplefilter("always", FunctionRestorationWarning)
    job = PipelineJob.load(Path("saved.json"))
    existing = job.nodes["compute"]
    assert job.add_from_template(Path("saved.json")) == {"compute": "compute", "rows": "rows"}
assert sum(w.category is FunctionRestorationWarning for w in captured) == 2
assert job.nodes["compute"] is existing
assert existing.stored_source().as_table()["y"].to_pylist() == [4]
""",
    )


_SYMMETRY_ROWS = {
    "left": [
        {"id": 1, "k": "a", "x1": 2, "x2": 20},
        {"id": 2, "k": "b", "x1": 4, "x2": 40},
    ],
    "right": [
        {"id": 1, "k": "a", "y1": 3, "y2": 30},
        {"id": 2, "k": "c", "y1": 5, "y2": 50},
    ],
}
"""Two tag and two data columns per side; only (1, "a") matches."""

_SYMMETRY_LAYOUTS = {
    # Table column order and declared tag order of each side.
    "declared": {
        "left": (["id", "k", "x1", "x2"], ["id", "k"]),
        "right": (["id", "k", "y1", "y2"], ["id", "k"]),
    },
    "permuted": {
        "left": (["x2", "k", "x1", "id"], ["k", "id"]),
        "right": (["y1", "id", "y2", "k"], ["id", "k"]),
    },
}


def _symmetry_source(tmp_path: Path, side: str, layout: str) -> CSVSource:
    columns, tags = _SYMMETRY_LAYOUTS[layout][side]
    path = tmp_path / f"{side}.csv"
    lines = [",".join(columns)] + [
        ",".join(str(row[name]) for name in columns) for row in _SYMMETRY_ROWS[side]
    ]
    _ = path.write_text("\n".join(lines) + "\n")
    return CSVSource(path, source_id=side, tag_columns=tags, tag_only_columns=True)


def _user_rows(table: pa.Table, columns: list[str]) -> list[dict[str, object]]:
    rows = table.select(columns).to_pylist()
    return sorted(rows, key=lambda row: (row["id"], row["k"]))


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("layout", ["declared", "permuted"])
@pytest.mark.parametrize("operator_type", [Join, SemiJoin, MergeJoin])
@pytest.mark.parametrize("reverse", [False, True])
def test_template_step_reuse_respects_join_argument_symmetry(
    tmp_path: Path,
    operator_type: type[Join] | type[SemiJoin] | type[MergeJoin],
    reverse: bool,
    layout: str,
    asynchronous: bool,
) -> None:
    """Importing a join step saved with its inputs in one order, then in the
    other, reuses the step only for a commutative operator (Join); SemiJoin and
    MergeJoin keep both orders as two steps with two identities. Every input has
    two tags and two data columns, in two layouts, on the sync and async paths
    (Codex final check on PR 733)."""
    left = _symmetry_source(tmp_path, "left", layout)
    right = _symmetry_source(tmp_path, "right", layout)
    paths = (tmp_path / "ordered.json", tmp_path / "swapped.json")
    for path, streams in zip(paths, ((left, right), (right, left)), strict=True):
        template = PipelineJob("publisher")
        with template:
            _ = operator_type()(*streams, label="joined")
        template.save(path)
    saved_hashes = [
        PipelineJob.load(path).nodes["joined"].node_hash() for path in paths
    ]
    first, second = paths[::-1] if reverse else paths
    first_inputs = ("right", "left") if reverse else ("left", "right")
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    _ = job.add_from_template(first)
    retained = job.nodes["joined"]

    labels = job.add_from_template(second)

    assert job.nodes["joined"] is retained
    if asynchronous:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()
    keys = ["id", "k"]
    data = {"left": ["x1", "x2"], "right": ["y1", "y2"]}
    joined_rows = [
        {"id": 1, "k": "a", "x1": 2, "x2": 20, "y1": 3, "y2": 30},
    ]
    if operator_type is Join:
        assert saved_hashes[0] == saved_hashes[1]
        assert labels["joined"] == "joined"
        assert "joined_2" not in job.nodes
        assert (
            _user_rows(retained.as_table(), keys + data["left"] + data["right"])
            == joined_rows
        )
        return
    assert saved_hashes[0] != saved_hashes[1]
    assert labels["joined"] == "joined_2"
    added = job.nodes["joined_2"]
    assert added.node_hash() != retained.node_hash()
    assert {retained.node_hash(), added.node_hash()} == set(saved_hashes)
    if operator_type is SemiJoin:
        # The result is the first argument's rows that match the second.
        for node, side in ((retained, first_inputs[0]), (added, first_inputs[1])):
            assert set(node.as_table().column_names) >= set(keys + data[side])
            assert not set(node.as_table().column_names) & set(
                data["right" if side == "left" else "left"]
            )
            assert _user_rows(node.as_table(), keys + data[side]) == [
                {name: row[name] for name in keys + data[side]} for row in joined_rows
            ]
    else:
        # MergeJoin: one row either way, its system tags named by argument index.
        for node in (retained, added):
            assert (
                _user_rows(node.as_table(), keys + data["left"] + data["right"])
                == joined_rows
            )
        assert set(retained.as_table().column_names) == set(
            added.as_table().column_names
        )


def test_template_adds_beside_pending_steps(tmp_path: Path) -> None:
    incoming = _csv(tmp_path / "incoming.csv", "incoming", 3)
    path = _named_template(tmp_path, incoming)
    existing = _csv(tmp_path / "existing.csv", "existing", 8)
    job = PipelineJob(database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = double.pod(existing, label="compute")
        assert job.add_from_template(path)["compute"] == "compute_2"
    _ = job.run()
    assert job.nodes["compute"].as_table()["z"].to_pylist() == [16]
    assert job.nodes["compute_2"].as_table()["y"].to_pylist() == [4]


def test_template_installs_matching_pending_step(tmp_path: Path) -> None:
    source = _csv(tmp_path / "source.csv", "rows", 3)
    template = PipelineJob("publisher")
    with template:
        _ = double.pod(source, label="first")
        _ = increment.pod(source, label="pending")
    path = tmp_path / "template.json"
    template.save(path)

    job = PipelineJob("recipient", database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = double.pod(source, label="first")
    job.compile()
    with job:
        _ = increment.pod(source, label="pending")
    assert "pending" not in job.nodes

    labels = job.add_from_template(path)

    assert labels["pending"] == "pending"
    assert job.nodes[labels["pending"]].label == "pending"


def test_template_keeps_source_slot_recaptured_by_a_pending_step(
    tmp_path: Path,
) -> None:
    """An import that compiles a pending capture of an existing source keeps the
    compiled slot (an import never rebuilds an existing node), and the slot stays
    owned by the job: unbinding it removes the job's binding."""
    existing = _csv(tmp_path / "existing.csv", "existing", 3)
    incoming = _csv(tmp_path / "incoming.csv", "incoming", 8)
    path = _named_template(tmp_path, incoming)
    job = PipelineJob("recipient", database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = double.pod(existing, label="first")
    job.compile()
    previous = job.nodes["existing"]
    assert isinstance(previous, SourceJobNode)
    with job:
        _ = increment.pod(existing, label="pending")
    _ = job.add_from_template(path)

    assert job.nodes["existing"] is previous
    assert "pending" in job.nodes
    assert previous.bound_source is job.sources["existing"] is existing
    previous.bound_source = None
    assert "existing" not in job.sources


def test_template_refuses_mixing_raw_source_capture_and_named_slot(
    tmp_path: Path,
) -> None:
    source = _csv(tmp_path / "shared.csv", "shared", 3)
    template_path = _named_template(tmp_path, source)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(source, label="direct")
    before = job.nodes

    with pytest.raises(ValueError, match="(?s)imported.*shared.*ITL-1559.*named slot"):
        job.add_from_template(template_path)

    assert job.nodes == before
    _ = job.run()
    assert job.nodes["direct"].as_table()["z"].to_pylist() == [6]


def test_template_reconnects_saved_job_result_source(tmp_path: Path) -> None:
    """A template's slot bound to another job's stored results is saved with its
    stored-result locator and reconnects on import: the slot is bound and the
    imported step computes (CodeRabbit on PR 733)."""
    _ = (tmp_path / "template_pods.py").write_text(_PODS)
    _process(
        tmp_path,
        _WRITE
        + """\
from template_pods import scale

consumer = PipelineJob("consumer", database=DeltaTableDatabase("consumer"))
results = job.nodes["total"].stored_source(source_id="published_results")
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
assert not job.unbound_sources, job.unbound_sources
job.run()
assert sorted(job.nodes["scale"].as_table()["scaled"].to_pylist()) == [70, 90]
""",
    )

    def saved_sources(name: str) -> dict[str, dict[str, object]]:
        document = json.loads((tmp_path / name).read_text())
        return cast("dict[str, dict[str, object]]", document["bindings"]["sources"])

    sources = saved_sources("consumer.json")
    assert sources == saved_sources("new-consumer.json")
    assert "stored_node" in sources["published_results"]
    assert json.loads((tmp_path / "unbound.json").read_text()) == []


def test_template_refuses_bound_cache_whose_recipe_keys_conflict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bound source that cannot resolve its keys live falls back to its recipe."""
    cached_file = tmp_path / "cached.csv"
    _ = cached_file.write_text("id,x\n1,2\n")
    cached = CachedSource(
        CSVSource(
            cached_file,
            source_id="shared",
            tag_columns=["id"],
            tag_only_columns=True,
            record_id_columns="id",
        ),
        cache_database=DeltaTableDatabase(tmp_path / "cache"),
    )
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(cached)
    retained = job.nodes
    assert list(job.sources.values()) == [cached]
    destination_file = tmp_path / "destination.csv"
    _ = destination_file.write_text("id,x\n1,2\n")
    template = _named_template(
        tmp_path,
        CSVSource(
            destination_file,
            source_id="shared",
            tag_columns=["id"],
            tag_only_columns=True,
            record_id_columns="x",
        ),
        "csv_slot",
    )
    # A restored cache over an unbound proxy resolves no keys live.
    monkeypatch.setattr(
        CachedSource, "_resolved_key_columns", property(lambda self: None)
    )

    with pytest.raises(
        InconsistentSourceError, match=r"shared.*different key columns"
    ) as error:
        _ = job.add_from_template(template)

    assert "csv_slot" in str(error.value)
    assert job.nodes == retained


def test_template_adding_steps_to_completed_job_resets_completion(
    tmp_path: Path,
) -> None:
    shared = _csv(tmp_path / "shared.csv", "shared", 3)
    template_path = _named_template(tmp_path, shared)
    other = _csv(tmp_path / "other.csv", "other", 8)
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(other, label="existing")
    _ = job.run()
    completed = tmp_path / "completed.json"
    job.save(completed)
    before = json.loads(completed.read_text())["run"]
    assert before["status"] == "complete" and before["run_id"] is not None

    labels = job.add_from_template(template_path)
    assert labels["compute"] == "compute"
    expanded = tmp_path / "expanded.json"
    job.save(expanded)
    after = json.loads(expanded.read_text())["run"]

    assert after["status"] == "pending" and after["run_id"] is None
    assert (
        after["node_job_content_hashes"]["existing"]
        == before["node_job_content_hashes"]["existing"]
    )
    _ = job.run()
    job.save(expanded)
    rerun = json.loads(expanded.read_text())["run"]
    assert rerun["status"] == "complete"
    assert rerun["run_id"] not in (None, before["run_id"])


@pytest.mark.parametrize("swap", [False, True], ids=["ab", "ba"])
def test_capture_over_a_loaded_operator_after_a_template_import_is_refused(
    tmp_path: Path, swap: bool
) -> None:
    """Pins today's behaviour (ITL-2104): after a template import into a loaded
    job, a capture over a retained MergeJoin is refused, in either saved argument
    order, never run with its inputs reordered (CodeRabbit on PR 733)."""
    first = _csv(tmp_path / "a.csv", "a", 2)
    second_path = tmp_path / "b.csv"
    _ = second_path.write_text("id,x\n1,5\n")
    second = CSVSource(
        second_path, source_id="b", tag_columns=["id"], tag_only_columns=True
    )
    database = DeltaTableDatabase(tmp_path / "store")
    saved = PipelineJob("recipient", database=database)
    with saved:
        _ = MergeJoin()(*((second, first) if swap else (first, second)), label="merged")
    saved.save(tmp_path / "recipient.json")
    template = PipelineJob("publisher")
    with template:
        _ = SelectDataColumns("x")(_csv(tmp_path / "t.csv", "t", 7), label="other")
    template.save(tmp_path / "template.json")

    job = PipelineJob.load(tmp_path / "recipient.json", database=database)
    _ = job.add_from_template(tmp_path / "template.json")
    with pytest.raises(InconsistentSourceError):
        with job:
            _ = SelectDataColumns("x")(job.nodes["merged"], label="picked")
    assert "picked" not in job.nodes


def test_template_import_with_pending_steps_keeps_an_attached_operator_node(
    tmp_path: Path,
) -> None:
    """An import that compiles pending steps never rebuilds or reattaches an existing
    node: an operator node with its own LOG database keeps it and its held run
    (CodeRabbit on PR 733; the ``with job:`` compile path is ITL-2122)."""
    from orcapod.types import CacheMode

    own = InMemoryArrowDatabase()
    job = PipelineJob("recipient", database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "a.csv", "a", 2), label="picked")
    job.compile()
    picked = job.nodes["picked"]
    picked.attach_databases(own, CacheMode.LOG)
    _ = job.run()
    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "b.csv", "b", 5), label="pending")

    _ = job.add_from_template(
        _named_template(tmp_path, _csv(tmp_path / "t.csv", "t", 7))
    )

    assert job.nodes["picked"] is picked
    assert picked._pipeline_database is own  # pyright: ignore[reportPrivateUsage]  # the attachment under test
    assert picked.as_table()["x"].to_pylist() == [2]
    assert "pending" in job.nodes and "compute" in job.nodes
    _ = job.run()
    assert job.nodes["pending"].as_table()["x"].to_pylist() == [5]
    assert job.nodes["compute"].as_table()["y"].to_pylist() == [8]


def _template_with_missing_default_named_csv(tmp_path: Path, name: str) -> Path:
    path = tmp_path / f"{name}.csv"
    _ = path.write_text("id,x\n1,1\n")
    source = CSVSource(path, tag_columns=["id"], tag_only_columns=True)
    template = PipelineJob(name)
    with template:
        _ = SelectDataColumns("x")(source, label=name)
    saved = tmp_path / f"{name}.json"
    template.save(saved)
    path.unlink()
    return saved


def test_template_imports_number_missing_default_named_slots_apart(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Slots of two imports are numbered in the merged job (#1, #2). The load
    warning shows neither the template's own number nor the saved slot key, which
    holds the file location, and points to job.unbound_sources (CodeRabbit on
    PR 733)."""
    first = _template_with_missing_default_named_csv(tmp_path, "first")
    second = _template_with_missing_default_named_csv(tmp_path, "second")
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())

    with caplog.at_level("WARNING"):
        _ = job.add_from_template(first)
        _ = job.add_from_template(second)

    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    loads = [m for m in warnings if "Could not reconstruct" in m]
    assert len(loads) == 2
    for message in loads:
        # The template numbers its slots on its own; the merged job numbers them
        # #1 and #2, so the warning shows no number (CodeRabbit on PR 733).
        assert "Could not reconstruct a source with a default name (csv)" in message
        assert "#1" not in message and "#2" not in message
        assert "job.unbound_sources" in message
        assert str(tmp_path) not in message
    assert len(job.unbound_sources) == 2
    summary = job.run()
    assert "Source slots #1, #2 are unbound" in summary.unbound_sources_message()


def test_loaded_operator_only_job_refuses_a_named_slot_over_its_direct_capture(
    tmp_path: Path,
) -> None:
    """A loaded operator-only job remembers which slot was a direct capture: an
    import naming the same source under another slot is refused, as before the
    save (ITL-1559; CodeRabbit on PR 733)."""
    source = _csv(tmp_path / "shared.csv", "shared", 3)
    template_path = _named_template(tmp_path, source)
    database = InMemoryArrowDatabase()
    job = PipelineJob("recipient", database=database)
    with job:
        _ = SelectDataColumns("x")(source, label="direct")
    job.save(tmp_path / "recipient.json")
    loaded = PipelineJob.load(tmp_path / "recipient.json", database=database)
    before = loaded.nodes

    with pytest.raises(ValueError, match="(?s)imported.*shared.*ITL-1559.*named slot"):
        _ = loaded.add_from_template(template_path)

    assert loaded.nodes == before


def test_template_shared_source_id_is_refused_for_its_schema_not_its_recipe(
    tmp_path: Path,
) -> None:
    """Two slots sharing a source id but not a content hash need no recipe: the
    import is refused for the differing schema, without serializing the existing
    source, whose metadata cannot be saved (CodeRabbit on PR 733)."""
    existing = _csv_with_schema_metadata(tmp_path / "existing.csv")
    job = PipelineJob("recipient", database=InMemoryArrowDatabase())
    with job:
        _ = double.pod(existing, label="retained")
    incoming_path = tmp_path / "incoming.csv"
    _ = incoming_path.write_text("id,x\n1,8.5\n")
    incoming = CSVSource(
        incoming_path, source_id="existing", tag_columns=["id"], tag_only_columns=True
    )
    with Pipeline("publisher") as blueprint:
        _ = SelectDataColumns("x")(
            SourceNode.from_stream(incoming, name="other"), label="picked"
        )
    publication = PipelineJob.from_pipeline(blueprint, sources={"other": incoming})
    publication.save(tmp_path / "template.json")
    retained = job.nodes

    with pytest.raises(InconsistentSourceError, match="different schemas") as raised:
        _ = job.add_from_template(tmp_path / "template.json")

    assert "metadata cannot be saved" not in str(raised.value)
    assert job.nodes == retained


def _direct_capture_template(tmp_path: Path, source: CSVSource) -> Path:
    job = PipelineJob("direct", database=InMemoryArrowDatabase())
    with job:
        _ = SelectDataColumns("x")(source, label="direct")
    path = tmp_path / "direct-template.json"
    job.save(path)
    return path


def test_imported_direct_capture_keeps_refusing_a_named_slot_over_it(
    tmp_path: Path,
) -> None:
    """A direct capture imported from a template stays a direct capture in the
    recipient, before and after a save and reload: a later import naming the same
    source under another slot is refused, as for an ordinary load (ITL-1559;
    Codex final check on PR 733)."""
    source = _csv(tmp_path / "shared.csv", "shared", 3)
    direct = _direct_capture_template(tmp_path, source)
    alias = _named_template(tmp_path, source, name="alias")
    database = InMemoryArrowDatabase()
    recipient = PipelineJob("recipient", database=database)
    _ = recipient.add_from_template(direct)
    before = recipient.nodes

    with pytest.raises(ValueError, match="(?s)alias.*shared.*ITL-1559.*named slot"):
        _ = recipient.add_from_template(alias)
    assert recipient.nodes == before

    recipient.save(tmp_path / "recipient.json")
    saved = json.loads((tmp_path / "recipient.json").read_text())
    assert saved["recording"]["direct_source_slots"] == ["shared"]
    reloaded = PipelineJob.load(tmp_path / "recipient.json", database=database)
    reloaded_before = reloaded.nodes

    with pytest.raises(ValueError, match="(?s)alias.*shared.*ITL-1559.*named slot"):
        _ = reloaded.add_from_template(alias)
    assert reloaded.nodes == reloaded_before


def test_empty_template_import_leaves_an_empty_dag(tmp_path: Path) -> None:
    """Importing an empty template gives the recipient the empty DAG an ordinary
    load of the same file has (Codex final check on PR 733)."""
    original = PipelineJob("empty", database=InMemoryArrowDatabase())
    with original:
        pass
    original.save(tmp_path / "empty.json")
    loaded = PipelineJob.load(tmp_path / "empty.json")
    recipient = PipelineJob("recipient", database=InMemoryArrowDatabase())

    assert recipient.add_from_template(tmp_path / "empty.json") == {}

    assert len(recipient.dag) == len(loaded.dag) == 0
    assert recipient.nodes == {}


def test_template_import_checks_destination_storage_only_for_added_nodes(
    tmp_path: Path,
) -> None:
    """An import checks the job's databases against the nodes it adds only: a
    retained operator with data-tags that logs to its own database is not checked
    against a job database that could not keep them (CodeRabbit on PR 733)."""
    from orcapod.databases import NoOpArrowDatabase
    from orcapod.types import CacheMode

    path = tmp_path / "a.csv"
    _ = path.write_text("id,x\n1,2\n")
    tagged = CSVSource(path, source_id="a", tag_columns=["id"], tag_only_columns=False)
    own = InMemoryArrowDatabase()
    job = PipelineJob("recipient", database=NoOpArrowDatabase(), auto_compile=False)
    with job:
        _ = SelectDataColumns(["id", "x"])(tagged, label="picked")
    job.compile()
    picked = job.nodes["picked"]
    picked.attach_databases(own, CacheMode.LOG)
    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "b.csv", "b", 5), label="pending")

    _ = job.add_from_template(
        _named_template(tmp_path, _csv(tmp_path / "t.csv", "t", 7))
    )

    assert job.nodes["picked"] is picked
    assert picked._pipeline_database is own  # pyright: ignore[reportPrivateUsage]  # the attachment under test
    assert "pending" in job.nodes and "compute" in job.nodes


def test_loaded_direct_capture_extended_before_an_import_still_refuses_a_named_slot(
    tmp_path: Path,
) -> None:
    """A loaded operator-only job extended with a branch over its directly captured
    source, which restores the capture recording, still refuses an import naming
    that source under another slot (ITL-1559; CodeRabbit on PR 733). Named slots
    sharing one source stay accepted (``test_add_template_beside_existing_steps``)."""
    source = _csv(tmp_path / "shared.csv", "shared", 3)
    alias = _named_template(tmp_path, source, name="alias")
    database = InMemoryArrowDatabase()
    job = PipelineJob("recipient", database=database)
    with job:
        _ = SelectDataColumns("x")(source, label="direct")
    job.save(tmp_path / "recipient.json")
    loaded = PipelineJob.load(tmp_path / "recipient.json", database=database)
    with loaded:
        _ = SelectDataColumns("x")(loaded.sources["shared"], label="branch")
    before = loaded.nodes

    with pytest.raises(ValueError, match="(?s)alias.*shared.*ITL-1559.*named slot"):
        _ = loaded.add_from_template(alias)
    assert loaded.nodes == before


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_a_compile_after_a_template_import_keeps_attached_nodes(
    tmp_path: Path, asynchronous: bool
) -> None:
    """A compile after an import keeps what is attached to the existing nodes.

    ITL-2122: the import gives every node to later compiles as it is; those compiles
    then attached the job's databases to every node, dropping a node's own database.
    Both a node from before the import and one the import added keep theirs, and a
    step recorded later takes the job's.
    """
    from orcapod.types import CacheMode

    default = InMemoryArrowDatabase()
    own = InMemoryArrowDatabase()
    imported_own = InMemoryArrowDatabase()
    job = PipelineJob("recipient", database=default, auto_compile=False)
    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "a.csv", "a", 2), label="picked")
    job.compile()
    picked = job.nodes["picked"]
    picked.attach_databases(own, CacheMode.LOG)
    _ = job.add_from_template(
        _named_template(tmp_path, _csv(tmp_path / "t.csv", "t", 7))
    )
    compute = job.nodes["compute"]
    compute.attach_databases(
        pipeline_database=imported_own, result_database=imported_own
    )

    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "b.csv", "b", 5), label="later")
    job.compile()

    assert job.nodes["picked"] is picked and job.nodes["compute"] is compute
    assert picked._pipeline_database is own  # pyright: ignore[reportPrivateUsage]  # the attachment under test
    assert picked.cache_mode == CacheMode.LOG
    if asynchronous:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()
    assert compute.as_table()["y"].to_pylist() == [8]
    assert job.nodes["later"].as_table()["x"].to_pylist() == [5]
    assert own.list_table_paths() != []
    assert any("increment" in path for path in imported_own.list_table_paths())
    assert not any("increment" in path for path in default.list_table_paths())


def test_a_compile_after_a_template_import_clears_held_runs(tmp_path: Path) -> None:
    """An ordinary compile drops the held runs of imported nodes, as of kept nodes.

    CodeRabbit on #742 (145eb0b): imported nodes bypassed the kept-node cleanup,
    so an imported function kept showing its previous rows after a compile, while
    a kept function read empty until the next run.
    """
    job = PipelineJob("recipient", database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "a.csv", "a", 2), label="picked")
    job.compile()
    _ = job.add_from_template(
        _named_template(tmp_path, _csv(tmp_path / "t.csv", "t", 7))
    )
    _ = job.run()
    compute = job.nodes["compute"]
    assert compute.as_table()["y"].to_pylist() == [8]

    with job:
        _ = SelectDataColumns("x")(_csv(tmp_path / "b.csv", "b", 5), label="later")
    job.compile()

    assert job.nodes["compute"] is compute
    assert compute.as_table().num_rows == 0
    assert job.nodes["picked"].as_table().num_rows == 0
    _ = job.run()
    assert compute.as_table()["y"].to_pylist() == [8]
