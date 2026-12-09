"""Stored job results can describe structural classes without the writer's code."""

import importlib
import json
from pathlib import Path
import subprocess
import sys
from types import ModuleType, SimpleNamespace

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode


_SNAPSHOT = """
def snapshot(nodes):
    def ordered(rows):
        return sorted(json.dumps(row, default=dataclasses.asdict, sort_keys=True)
                      for row in rows)

    results = {}
    for label in ("produced", "exploded", "scored"):
        node = nodes[label]
        rows = [{**tag.as_dict(), **data.as_dict()} for tag, data in node.iter_data()]
        assert rows, label
        if label in ("produced", "exploded"):
            for row in rows:
                assert dataclasses.is_dataclass(row["baseline"].detail)
                assert dataclasses.is_dataclass(row["reference"].detail)
                for key in ("scores", "alternates"):
                    values = row[key] if label == "produced" else [row[key]]
                    assert all(dataclasses.is_dataclass(value.detail) for value in values)
        results[label] = [ordered(node.as_table().to_pylist()), ordered(rows)]
    return results
"""

_WRITER = """
import dataclasses
import json
from pathlib import Path
import sys

import orcapod as op
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import DictSource
from orcapod.types import CacheMode

@op.dataclass
class Detail:
    unit_id: int
    score: float

@op.dataclass
class Score:
    detail: Detail
    weight: int

@op.dataclass
class Summary:
    detail: Detail
    count: int

@op.function_pod(output_keys=("positions", "scores", "alternates", "weights",
                             "baseline", "reference", "offset", "scale"))
def produce(x: int, y: int) -> tuple[
    list[int], list[Score], list[Score], list[int], Summary, Summary, int, int
]:
    first = Score(Detail(x, y / 2), 2)
    second = Score(Detail(y, x / 2), 3)
    return ([x, y], [first, second], [second, first], [2, 3],
            Summary(first.detail, x), Summary(second.detail, y), x + y, x - y)

@op.function_pod(output_keys=("weighted", "adjusted"))
def score(positions: int, scores: Score, offset: int) -> tuple[float, int]:
    return positions * scores.detail.score, offset + scores.weight

root = Path(sys.argv[1])
reverse = sys.argv[2] == "reverse"
rows = [{"unit": 1, "trial": 2, "x": 3, "y": 4},
        {"unit": 2, "trial": 1, "x": 5, "y": 7}]
if reverse:
    rows = [dict(reversed(tuple(row.items()))) for row in rows]
source = DictSource(rows, tag_columns=["trial", "unit"] if reverse else ["unit", "trial"],
                    tag_only_columns=True)
database = DeltaTableDatabase(root / "store")
job = op.PipelineJob("class_results", database=database)
with job:
    produced = produce.pod(source, label="produced")
    exploded = produced.explode("positions", "scores", "alternates", "weights",
                                index_tag="position", label="exploded")
    score.pod(exploded, label="scored")
job.nodes["exploded"].attach_databases(database.at(*job.name), cache_mode=CacheMode.LOG)
job.run()
job.save(root / "job.json")
"""

_READER = """
import dataclasses
import importlib.util
import json
from pathlib import Path
import sys
import warnings

from orcapod import PipelineJob
from orcapod.errors import ProvisionalHashWarning

assert importlib.util.find_spec("structural_writer") is None
path = Path(sys.argv[1])
with warnings.catch_warnings():
    warnings.simplefilter("ignore", ProvisionalHashWarning)
    view = PipelineJob.load(path, read_only=True)
if len(sys.argv) == 3:
    # The source-only view exposes stored results. Use the save-capable job from
    # the same process, where the read-only load has registered the rebuilt types.
    PipelineJob.load(path).save(sys.argv[2])
"""


@pytest.mark.parametrize("layout", ["forward", "reverse"])
def test_read_only_restores_structural_columns_from_saved_schema(
    tmp_path: Path, layout: str
) -> None:
    """A fresh process reads and re-saves structural columns across Explode."""
    writer = tmp_path / "structural_writer.py"
    writer.write_text(
        _WRITER + _SNAPSHOT + "\nprint(json.dumps(snapshot(job.nodes)))\n"
    )
    saved = subprocess.run(
        [sys.executable, str(writer), str(tmp_path), layout],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    writer.unlink()
    reader = tmp_path / "reader.py"
    reader.write_text(
        _READER + _SNAPSHOT + "\nprint(json.dumps(snapshot(view.nodes)))\n"
    )
    original = tmp_path / "job.json"
    resaved = tmp_path / "resaved.json"
    expected = json.loads(saved.stdout.splitlines()[-1])
    for args in ([str(original), str(resaved)], [str(resaved)]):
        loaded = subprocess.run(
            [sys.executable, str(reader), *args],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert json.loads(loaded.stdout.splitlines()[-1]) == expected


def test_read_only_keeps_other_slot_schemas_when_field_module_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing annotation import leaves only its slot's Arrow schemas unavailable."""
    writer = tmp_path / "writer.py"
    writer.write_text("""
from pathlib import Path
import sys

from numpy import int32

from orcapod import PipelineJob, SourceNode, dataclass, function_pod
from orcapod.types import Schema

@dataclass
class Measurement:
    count: int32

@function_pod(output_keys="count")
def count(value: Measurement) -> int:
    return int(value.count)

@function_pod(output_keys="adjusted")
def adjust(offset: int) -> int:
    return offset + 1

job = PipelineJob("measurements")
with job:
    tags = Schema({"id": int})
    measurements = SourceNode("measurements", tags, Schema({"value": Measurement}))
    reference = SourceNode("reference", tags, Schema({"offset": int}))
    count.pod(measurements, label="count")
    adjust.pod(reference, label="adjust")
job.save(Path(sys.argv[1]))
""")
    path = tmp_path / "job.json"
    subprocess.run([sys.executable, str(writer), str(path)], check=True)

    def import_field_module(name: str) -> ModuleType:
        if name == "numpy":
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return importlib.import_module(name)

    # Simulate a missing module for annotation resolution in this fresh reader.
    monkeypatch.setattr(
        "orcapod.logical_types.type_utils.importlib",
        SimpleNamespace(import_module=import_field_module),
    )
    view = PipelineJob.load(path, read_only=True)
    slots = {
        node.label: node
        for node in view._dag  # pyright: ignore[reportPrivateUsage]  # the view exposes stored results, not source slots
        if isinstance(node, SourceJobNode)
    }
    with pytest.raises(ValueError, match="SourceNode 'measurements'.*Arrow types"):
        _ = slots["measurements"].arrow_schemas
    tags, data = slots["reference"].arrow_schemas
    assert tags.equals(pa.schema([pa.field("id", pa.int64(), nullable=False)]))
    assert data.equals(pa.schema([pa.field("offset", pa.int64(), nullable=False)]))
