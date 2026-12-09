"""Diagram the saved graph without using the job's original inputs or code."""

from __future__ import annotations

import html
import json
import shutil
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Never

import pytest

from orcapod import PipelineJob, SourceOnlyPipelineJob, function_pod
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.streams.view import StreamView
from orcapod.databases import InMemoryArrowDatabase
from orcapod.operators import SelectDataColumns, SemiJoin
from orcapod.pipeline import PipelineDiagram
from orcapod.pipeline.diagram import Direction
from orcapod.sources import DerivedSource, DictSource
from orcapod.types import CacheMode
from orcapod.types.provenance import Highlight
from tests.test_pipeline.test_diagram import _run_view


@function_pod(output_keys=("total", "difference"))
def summarize(x: int, y: int) -> tuple[int, int]:
    """Produce two result columns."""
    return x + y, x - y


@pytest.fixture(params=[False, True], ids=["original", "reordered"])
def saved_job(
    request: pytest.FixtureRequest, tmp_path: Path
) -> tuple[Path, InMemoryArrowDatabase]:
    """Save a branched job with multiple stored and unavailable outputs."""
    reverse = bool(request.param)
    tags = ["unit", "trial"]
    measures = {"unit": "a", "trial": 1, "x": 7, "y": 3}
    approvals = {"unit": "a", "trial": 1, "approved": True, "note": "checked"}
    db = InMemoryArrowDatabase()
    job = PipelineJob("report", database=db)
    with job:
        sources = {
            name: DictSource(
                [dict(list(row.items())[::-1]) if reverse else row],
                source_id=name,
                tag_columns=tags[::-1] if reverse else tags,
                tag_only_columns=True,
            )
            for name, row in (
                [("approvals", approvals), ("measures", measures)]
                if reverse
                else [("measures", measures), ("approvals", approvals)]
            )
        }
        chosen = sources["measures"].select_data_columns(
            ("y", "x") if reverse else ("x", "y"), label="chosen"
        )
        accepted = SemiJoin(label="accepted")(chosen, sources["approvals"])
        _ = summarize.pod(chosen, label="all_results")
        selected = accepted.select_data_columns(("x", "y"), label="accepted_columns")
        _ = summarize.pod(selected, label="accepted_results")
    job.nodes["chosen"].attach_databases(db.at(*job.name), cache_mode=CacheMode.LOG)
    assert job.run().ok
    path = tmp_path / "report.json"
    job.save(path)
    return path, db


def _without_run_facts(model: dict[str, Any]) -> dict[str, Any]:
    """Compare diagram content shared by both views of a job."""
    for node in model["nodes"]:
        node.pop("status")
        node["facts"] = [
            fact
            for fact in node["facts"]
            if fact[0] not in {"source access", "stored results"}
        ]
    return model


def _geometry(diagram: PipelineDiagram) -> list[tuple[str, dict[str, str]]]:
    """Read the positioned graph from its public SVG output."""
    root = ET.fromstring(diagram.to_svg())
    attributes = {"transform", "x", "y", "width", "height", "rx", "d"}
    return [
        (element.tag, {k: v for k, v in element.attrib.items() if k in attributes})
        for element in root.iter()
        if element.tag.endswith(("}path", "}rect")) or "transform" in element.attrib
    ]


@pytest.mark.parametrize("collapse", [False, True])
@pytest.mark.parametrize("direction", ["LR", "TB"])
def test_read_only_diagram_matches_the_loaded_graph(
    saved_job: tuple[Path, InMemoryArrowDatabase],
    direction: Direction,
    collapse: bool,
) -> None:
    path, db = saved_job
    loaded = PipelineJob.load(path, db)
    view = PipelineJob.load(path, db, read_only=True)
    highlight = Highlight(nodes=frozenset({"accepted", "accepted_results"}))
    actual = view.diagram(direction=direction, collapse=collapse, highlight=highlight)
    expected = loaded.diagram(
        direction=direction, collapse=collapse, highlight=highlight
    )
    model = actual.to_dict()
    assert not any(node["status"] for node in model["nodes"])
    assert (
        "accepted_columns" in {node["label"] for node in model["nodes"]}
    ) != collapse
    assert any(edge.get("constrains") for edge in model["edges"])
    assert _without_run_facts(model) == _without_run_facts(expected.to_dict())
    assert _geometry(actual) == _geometry(expected)


def test_read_only_diagram_display_computes_nothing(
    saved_job: tuple[Path, InMemoryArrowDatabase],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path, db = saved_job
    view = PipelineJob.load(path, db, read_only=True)

    def forbidden(*_args: object, **_kwargs: object) -> Never:
        raise AssertionError("diagram touched a source, ran code or used the database")

    for name in dir(InMemoryArrowDatabase):
        if not name.startswith("_") and callable(getattr(InMemoryArrowDatabase, name)):
            monkeypatch.setattr(InMemoryArrowDatabase, name, forbidden)
    for cls, names in (
        (DictSource, ("as_table", "iter_data", "check_for_new_data", "from_config")),
        (DerivedSource, ("as_table", "iter_data", "check_for_new_data")),
        (PythonDataFunction, ("call", "async_call")),
        (SelectDataColumns, ("process", "from_config")),
        (SemiJoin, ("process", "from_config")),
    ):
        for name in names:
            monkeypatch.setattr(cls, name, forbidden)

    assert isinstance(view, SourceOnlyPipelineJob)
    assert not hasattr(view, "bind")
    with pytest.raises(RuntimeError, match="cannot run"):
        view.run()
    diagram = view.diagram()
    assert isinstance(diagram, PipelineDiagram)
    print(diagram)
    listing = capsys.readouterr().out
    assert listing == f"{diagram.to_text()}\n"
    assert listing.startswith("Job 'report': 7 nodes\n")
    assert "accepted_results (function pod) <- accepted_columns" in listing
    bundle = view._repr_mimebundle_()
    assert bundle["text/plain"] == diagram.to_text()
    document = bundle["text/html"]
    assert 'class="op-dag-picture"' in document
    embedded = document.split('class="op-dag-model">', 1)[1].split("</script>", 1)[0]
    model = json.loads(embedded)
    assert model == diagram.to_dict()
    assert set(view.nodes) == {"chosen", "all_results", "accepted_results"}
    assert set(view.labels) == set(view.nodes) | set(view.unavailable)
    for node in model["nodes"]:
        label = node["label"]
        assert node["status"] == ""
        assert node["tag_schema"]
        assert node["data_schema"]
        fact = (
            "source access" if label in {"approvals", "measures"} else "stored results"
        )
        availability = dict(node["facts"])[fact]
        if fact == "source access":
            assert availability == "reader configured from the saved source"
        elif label in view.nodes:
            assert availability == "reader configured (matching rows checked on read)"
        else:
            assert availability == f"no reader ({view.unavailable[label]})"
    assert "<pre>" in view.diagram(max_nodes=1).to_html()

    # Reprs share the no-I/O rule of the diagram.
    assert (
        str(view)
        == repr(view)
        == (
            "Read-only job 'report' (provisional) — 3 readable sources, 4 without a reader\n"
            "  See .nodes for readers, .unavailable for reasons and .diagram() for the graph."
        )
    )
    kinds = {
        "approvals": "source",
        "measures": "source",
        "chosen": "operator",
        "accepted": "operator",
        "accepted_columns": "operator",
        "all_results": "function pod",
        "accepted_results": "function pod",
    }
    lines = ["Job sources and stored results"]
    for label in view.labels:
        state = (
            "reader configured (matching rows checked on read)"
            if label in view.nodes
            else f"no reader ({view.unavailable[label]})"
        )
        lines.append(f"  {label!r} ({kinds[label]}) — {state}")
    assert repr(view.nodes) == "\n".join(lines)
    source = view.nodes["accepted_results"]
    assert str(source) == repr(source)
    results = repr(source).splitlines()
    assert (
        results[0]
        == "Stored results from job 'report' · 'accepted_results' (function pod)"
    )
    assert set(results[1].removeprefix("  Tags (").removesuffix(")").split(", ")) == {
        "unit: str",
        "trial: int",
    }
    assert results[2] == "  Data (total: int, difference: int)"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not on PATH")
def test_selecting_a_saved_node_shows_its_schema_and_availability(
    saved_job: tuple[Path, InMemoryArrowDatabase], tmp_path: Path
) -> None:
    path, db = saved_job
    view = PipelineJob.load(path, db, read_only=True)
    available, unavailable = _run_view(
        view.diagram().to_html(),
        [
            {"op": "run", "width": 400},
            {"op": "select", "label": "accepted_results"},
            {"op": "observe"},
            {"op": "select", "label": "accepted"},
            {"op": "observe"},
        ],
        tmp_path,
    )
    assert "total: int" in available["panelText"]
    assert (
        "stored resultsreader configured (matching rows checked on read)"
        in available["panelText"]
    )
    assert (
        f"stored resultsno reader ({view.unavailable['accepted']})"
        in unavailable["panelText"]
    )
    assert "not run" not in unavailable["panelText"]


def test_stored_node_source_display_uses_head(
    saved_job: tuple[Path, InMemoryArrowDatabase],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, db = saved_job
    view = PipelineJob.load(path, db, read_only=True)
    original_head = DerivedSource.head
    previews: list[tuple[str, dict[str, Any]]] = []

    def forbidden(*_args: object, **_kwargs: object) -> Never:
        raise AssertionError(
            "preview computed, checked a source or wrote to the database"
        )

    def checked_head(source: DerivedSource, **kwargs: Any) -> StreamView:
        preview = original_head(source, **kwargs)
        previews.append((preview.label, kwargs))
        return preview

    monkeypatch.setattr(DerivedSource, "head", checked_head)
    for cls, methods in (
        (InMemoryArrowDatabase, ("add_record", "add_records", "flush")),
        (DerivedSource, ("as_table", "iter_data", "check_for_new_data")),
        (PythonDataFunction, ("call", "async_call")),
        (SelectDataColumns, ("process",)),
    ):
        for method in methods:
            monkeypatch.setattr(cls, method, forbidden)

    for label, data_column in (("chosen", "x"), ("accepted_results", "total")):
        source = view.nodes[label]
        assert isinstance(source, DerivedSource)
        document = source._repr_html_()
        assert document.startswith(f"<pre>{html.escape(repr(source))}</pre>")
        assert "1 stored row" in document
        assert f">{data_column}</th>" in document
    assert previews == [
        (label, {"columns": {"sort_by_tags": True}})
        for label in ("chosen", "accepted_results")
    ]
