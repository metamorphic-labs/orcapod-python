"""Independent review probes for the pinned read-only display."""

from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.operators import SemiJoin
from orcapod.pipeline.diagram import Direction
from orcapod.pipeline.source_only_job import SourceOnlyPipelineJob
from orcapod.sources import CSVSource, DictSource
from orcapod.types import CacheMode
from orcapod.types.provenance import Highlight
from tests.test_pipeline.loaded_job.test_source_only_diagram import (
    _geometry,
    _without_run_facts,
    summarize,
)
from tests.test_pipeline.loaded_job.test_source_only_diagram import (
    saved_job as saved_job,
)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("collapse,direction", [(True, "TB"), (False, "LR")])
def test_recoverable_csv_sources_match_loaded_job(
    tmp_path: Path,
    reverse: bool,
    collapse: bool,
    direction: Direction,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = InMemoryArrowDatabase()
    job = PipelineJob("report", database=db)
    tables = [
        ("measures", "unit,trial,x,y", ["a,1,7,3", "b,2,8,4"]),
        ("approvals", "unit,trial,approved,weight", ["a,1,1,9", "b,2,0,8"]),
    ]
    with job:
        sources = {}
        for label, header, rows in tables[::-1] if reverse else tables:
            path = tmp_path / f"{label}.csv"
            csv_rows = [header, *rows]
            if reverse:
                csv_rows = [",".join(line.split(",")[::-1]) for line in csv_rows]
            path.write_text("\n".join(csv_rows) + "\n")
            sources[label] = CSVSource(
                path,
                source_id=label,
                label=f"{label} display",
                tag_columns=["trial", "unit"] if reverse else ["unit", "trial"],
                tag_only_columns=True,
            )
        chosen = sources["measures"].select_data_columns(
            ("y", "x") if reverse else ("x", "y"), label="chosen"
        )
        accepted = SemiJoin(label="accepted")(chosen, sources["approvals"])
        _ = summarize.pod(chosen, label="all_results")
        selected = accepted.select_data_columns(("x", "y"), label="accepted_columns")
        _ = summarize.pod(selected, label="accepted_results")
    job.nodes["chosen"].attach_databases(db.at(*job.name), cache_mode=CacheMode.LOG)
    assert job.run().ok
    path = tmp_path / "job.json"
    job.save(path)
    normal = PipelineJob.load(path, db)
    assert not normal.unbound_sources

    def unexpected_source(*_args: object, **_kwargs: object) -> CSVSource:
        raise AssertionError("read-only display must not reconstruct a source")

    monkeypatch.setattr(CSVSource, "from_config", unexpected_source)
    view = PipelineJob.load(path, db, read_only=True)
    highlight = Highlight(
        nodes=frozenset({"accepted", "accepted_columns", "accepted_results"}),
        edges=frozenset(
            {("accepted", "accepted_columns"), ("accepted_columns", "accepted_results")}
        ),
    )
    expected = normal.diagram(
        collapse=collapse, direction=direction, highlight=highlight
    )
    actual = view.diagram(collapse=collapse, direction=direction, highlight=highlight)
    assert _geometry(actual) == _geometry(expected)
    assert _without_run_facts(actual.to_dict()) == _without_run_facts(
        expected.to_dict()
    )


def test_availability_does_not_claim_rows_in_an_empty_store(
    saved_job: tuple[Path, InMemoryArrowDatabase],
) -> None:
    path, db = saved_job
    view = PipelineJob.load(
        path, db, result_database=InMemoryArrowDatabase(), read_only=True
    )
    label = "accepted_results"
    assert view.nodes[label].stored_result_origin is None
    with pytest.raises(RuntimeError, match="no matching stored rows"):
        _ = view.nodes[label].head()
    node = next(n for n in view.diagram().to_dict()["nodes"] if n["label"] == label)
    state = "reader configured (matching rows checked on read)"
    assert dict(node["facts"])["stored results"] == state
    assert f"'{label}' (function pod) — {state}" in repr(view.nodes)


class ObservedType(type):
    active = False
    names: list[str] = []

    def __getattribute__(cls, name: str) -> object:
        if ObservedType.active:
            ObservedType.names.append(name)
        return super().__getattribute__(name)


@dataclasses.dataclass
class Reading(metaclass=ObservedType):
    value: int


@function_pod(output_keys=("reading", "difference"))
def logical_summary(x: int, y: int) -> tuple[Reading, int]:
    """Return a logical column and a primitive column from the saved pod."""
    return Reading(x + y), x - y


@pytest.fixture
def logical_view(tmp_path: Path) -> SourceOnlyPipelineJob:
    db = InMemoryArrowDatabase()
    job = PipelineJob("logical", database=db)
    with job:
        source = DictSource(
            [{"unit": "a", "trial": 1, "x": 7, "y": 3}],
            source_id="input",
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
        )
        _ = logical_summary.pod(source, label="summary")
    assert job.run().ok
    path = tmp_path / "job.json"
    job.save(path)
    return PipelineJob.load(path, db, read_only=True)


@pytest.mark.parametrize("display", ["diagram", "bundle", "repr", "str", "html"])
def test_schema_display_runs_no_user_type_hooks(
    logical_view: SourceOnlyPipelineJob, display: str
) -> None:
    view = logical_view
    source = view.nodes["summary"]
    methods = {
        "diagram": lambda: view.diagram().to_html(),
        "bundle": view._repr_mimebundle_,
        "repr": lambda: repr(source),
        "str": lambda: str(source),
        "html": source._repr_html_,
    }
    ObservedType.names = []
    ObservedType.active = True
    try:
        result = methods[display]()
    finally:
        ObservedType.active = False
    assert ObservedType.names == []
    assert "Reading" in str(result)


def test_default_diagrams_have_the_same_geometry(
    saved_job: tuple[Path, InMemoryArrowDatabase],
) -> None:
    path, db = saved_job
    normal = PipelineJob.load(path, db)
    view = PipelineJob.load(path, db, read_only=True)
    assert _geometry(view.diagram()) == _geometry(normal.diagram())
