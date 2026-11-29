"""A pipeline binds each source content hash to a single object (ITL-1469)."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any, cast

import pytest

from orcapod import Pipeline, PipelineJob, function_pod, side_effect_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError, SourceSpecMismatchError
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    StatusObserver,
    SyncPipelineOrchestrator,
)
from orcapod.protocols.core_protocols import SourceProtocol, StreamProtocol
from orcapod.side_effects import SideEffectPod
from orcapod.sources import CSVSource, DictSource

Orchestrator = type[AsyncPipelineOrchestrator] | type[SyncPipelineOrchestrator]
ORCHESTRATORS = [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
ROWS = [{"t1": "a", "t2": "b", "x": 1, "y": 2}, {"t1": "c", "t2": "d", "x": 3, "y": 4}]


@function_pod(output_keys="out")
def total(x: int, y: int) -> int:
    """Add the two data columns."""
    return x + y


@function_pod(output_keys="out")
def difference(x: int, y: int) -> int:
    """Subtract the second data column from the first."""
    return x - y


@function_pod(output_keys="out")
def product(x: int, y: int) -> int:
    """Multiply the two data columns."""
    return x * y


def _source(
    tmp_path: Path, kind: str, name: str, *, reverse: bool = False, change: bool = False
) -> DictSource | CSVSource:
    """Build the named source with optional changes to values and column order."""
    rows = [dict(row) for row in ROWS]
    if change:
        rows[-1]["y"] = 40
    columns = ["t1", "t2", "x", "y"]
    tags = ["t1", "t2"]
    if reverse:
        columns.reverse()
        tags.reverse()
    if kind == "csv":
        path = tmp_path / f"{name}-{reverse}.csv"
        path.write_text(
            ",".join(columns)
            + "\n"
            + "".join(",".join(str(row[col]) for col in columns) + "\n" for row in rows)
        )
        return CSVSource(
            str(path), source_id=name, tag_columns=tags, tag_only_columns=True
        )
    return DictSource(
        [{col: row[col] for col in columns} for row in rows],
        source_id=name,
        tag_columns=tags,
        tag_only_columns=True,
    )


def _shifted_source(name: str, offset: int) -> DictSource:
    """Build a fixture whose output values distinguish it from other slot bindings."""
    return DictSource(
        [{**row, "x": int(row["x"]) + offset} for row in ROWS],
        source_id=name,
        tag_columns=["t1", "t2"],
        tag_only_columns=True,
    )


def _pair(
    tmp_path: Path, kind: str, reverse: bool
) -> tuple[DictSource | CSVSource, DictSource | CSVSource]:
    """Return distinct sources with the same content hash and optional row changes."""
    first = _source(tmp_path, kind, "shared")
    second = _source(tmp_path, kind, "shared", reverse=True, change=kind != "equal")
    assert first is not second
    assert first.content_hash() == second.content_hash()
    return (second, first) if reverse else (first, second)


def _job(tmp_path: Path, slots: tuple[str, ...] = ("a", "b")) -> PipelineJob:
    """Compile independent slots with different sources and function identities."""
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        for slot, compute in zip(slots, (total, difference, product)):
            compute.pod(_source(tmp_path, "dict", slot), label=f"result_{slot}")
    return job


def _rebind(job: PipelineJob, sources: dict[str, StreamProtocol], setter: bool) -> None:
    """Rebind by independent setter calls or one atomic batch."""
    if setter:
        for name, source in sources.items():
            job.nodes_by_label[name].bound_source = source
    else:
        job.bind(sources=sources)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["equal", "different", "csv"])
@pytest.mark.parametrize("graph_type", [Pipeline, PipelineJob])
def test_capture_refuses_two_objects_with_one_hash(
    tmp_path: Path,
    graph_type: type[Pipeline] | type[PipelineJob],
    kind: str,
    reverse: bool,
) -> None:
    first, second = _pair(tmp_path, kind, reverse)
    with graph_type("registration") as graph:
        total.pod(first, label="first")
        with pytest.raises(
            InconsistentSourceError, match="distinct source objects"
        ) as error:
            total.pod(second, label="second")
    for part in ("step 'first'", "step 'second'", "reuse", "source_id"):
        assert part in str(error.value)
    assert "second" not in graph.nodes_by_label


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["equal", "different", "csv"])
def test_bind_refuses_two_objects_with_one_hash(
    tmp_path: Path, kind: str, reverse: bool
) -> None:
    first, second = _pair(tmp_path, kind, reverse)
    job = _job(tmp_path)
    before = job.sources.copy()
    with pytest.raises(
        InconsistentSourceError, match="distinct source objects"
    ) as error:
        job.bind(sources={"a": first, "b": second})
    assert "slot 'a'" in str(error.value) and "slot 'b'" in str(error.value)
    assert job.sources == before

    job.bind(sources={"a": first, "b": first})
    assert job.sources["a"] is job.sources["b"] is first
    job.bind(sources={"a": _source(tmp_path, kind, "replacement")})
    job.bind(sources={"b": second})
    assert job.sources["b"] is second


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["equal", "different", "csv"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_run_refuses_two_objects_with_one_hash(
    tmp_path: Path, kind: str, reverse: bool, orchestrator: Orchestrator
) -> None:
    first, second = _pair(tmp_path, kind, reverse)
    job = _job(tmp_path)
    # Inject invalid job state to exercise the run-time check independently.
    job.nodes_by_label["a"]._bind(first)
    job.nodes_by_label["b"]._bind(second)
    with pytest.raises(
        InconsistentSourceError, match="distinct source objects"
    ) as error:
        job.run(orchestrator=orchestrator())
    assert "slot 'a'" in str(error.value) and "slot 'b'" in str(error.value)
    assert job.last_run is None


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["equal", "different", "csv"])
def test_load_refuses_different_configs_that_rebuild_to_one_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str, reverse: bool
) -> None:
    from orcapod.pipeline import serialization

    first, second = _pair(tmp_path, kind, reverse)
    job = _job(tmp_path)
    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())
    saved["bindings"]["sources"] = {"a": first.to_config(), "b": second.to_config()}
    if kind != "csv":
        # In-memory sources have no persisted rows. Simulate their reconstruction
        # from distinct configs without changing the saved-format support for them.
        for name in ("a", "b"):
            saved["bindings"]["sources"][name]["fixture_slot"] = name
        restored = {"a": first, "b": second}
        monkeypatch.setattr(
            serialization,
            "resolve_source_from_config",
            lambda config: restored[config["fixture_slot"]],
        )
    path.write_text(json.dumps(saved))
    with pytest.raises(
        InconsistentSourceError, match="distinct source objects"
    ) as error:
        PipelineJob.load(path)
    assert "slot 'a'" in str(error.value) and "slot 'b'" in str(error.value)


@pytest.mark.parametrize("reverse", [False, True])
def test_load_refuses_one_source_id_with_different_key_columns(
    tmp_path: Path, reverse: bool
) -> None:
    csv = _source(tmp_path, "csv", "shared")
    job = _job(tmp_path)
    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())
    first = {**csv.to_config(), "record_id_columns": ["t1", "x"]}
    second = {**csv.to_config(), "record_id_columns": ["t2", "y"]}
    configs = (second, first) if reverse else (first, second)
    saved["bindings"]["sources"] = dict(zip(("a", "b"), configs, strict=True))
    path.write_text(json.dumps(saved))

    with pytest.raises(InconsistentSourceError, match="different key columns") as error:
        PipelineJob.load(path)
    assert "slot 'a'" in str(error.value) and "slot 'b'" in str(error.value)
    assert "ITL-1506" in str(error.value)


@pytest.mark.parametrize("slots", [("a", "b"), ("c", "b", "a")])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_load_reuses_one_object_for_identical_saved_configs(
    tmp_path: Path, slots: tuple[str, ...], orchestrator: Orchestrator
) -> None:
    job = _job(tmp_path, slots)
    db = InMemoryArrowDatabase()
    source = _source(tmp_path, "csv", "shared")
    job.bind(database=db, sources=dict.fromkeys(slots, source))
    job.run(orchestrator=orchestrator())
    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())
    configs = saved["bindings"]["sources"]
    assert all(configs[name] == configs[slots[0]] for name in slots)

    loaded = PipelineJob.load(path, database=db)
    shared = loaded.sources[slots[0]]
    for name in slots:
        assert loaded.sources[name] is shared
    copied = tmp_path / "copied.json"
    loaded.save(copied)
    assert copied.read_bytes() == path.read_bytes()

    def rows(graph: PipelineJob, name: str) -> list[dict[str, Any]]:
        return (
            graph.nodes_by_label[name]
            .as_table(columns={"sort_by_tags": True})
            .to_pylist()
        )

    stored = {
        table_path: db.get_all_records(table_path)
        for table_path in db.list_table_paths()
    }
    loaded.run(orchestrator=orchestrator(), load_only=True)
    for name in slots:
        assert rows(loaded, name) == ROWS
        assert rows(loaded, f"result_{name}") == rows(job, f"result_{name}")
    assert {
        table_path: db.get_all_records(table_path)
        for table_path in db.list_table_paths()
    } == stored

    replacement = _source(tmp_path, "csv", "replacement")
    loaded.bind(sources={slots[0]: replacement})
    assert loaded.sources[slots[0]] is replacement
    for name in slots[1:]:
        assert loaded.sources[name] is shared


@pytest.mark.parametrize("reverse_keys", [False, True])
def test_load_shares_repeated_configs_written_by_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reverse_keys: bool
) -> None:
    # origin/main (f55ed6d7) wrote a separate, identical config for each of two
    # distinct CSVSource objects bound to different slots.
    fixture = Path(__file__).with_name("fixtures") / "itl_1469_main_shared_source.json"
    configs = json.loads(fixture.read_text())["bindings"]["sources"]
    assert configs["a"] == configs["b"]
    monkeypatch.chdir(tmp_path)
    Path("shared.csv").write_text("t1,t2,x,y\na,b,1,2\nc,d,3,4\n")
    path = fixture
    if reverse_keys:
        saved = json.loads(fixture.read_text())
        sources = saved["bindings"]["sources"]
        sources["b"] = dict(reversed(sources["b"].items()))
        path = tmp_path / "reordered.json"
        path.write_text(json.dumps(saved))

    job = PipelineJob.load(path)
    assert job.sources["a"] is job.sources["b"]
    assert job.nodes_by_label["a"].as_table().to_pylist() == ROWS
    assert job.nodes_by_label["b"].as_table().to_pylist() == ROWS


@pytest.mark.parametrize("slots", [("a",), ("a", "b")], ids=["ordinary", "shared"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_status_keeps_main_run_uri(
    tmp_path: Path, slots: tuple[str, ...], orchestrator: Orchestrator
) -> None:
    """Persist the URI measured on main (208ce487) for both graph shapes."""
    db = InMemoryArrowDatabase()
    with PipelineJob("check", database=db) as job:
        for slot in slots:
            total.pod(_source(tmp_path, "dict", slot), label=f"total_{slot}")
    source = _source(tmp_path, "dict", "shared")
    job.bind(sources=dict.fromkeys(slots, source))

    observer = StatusObserver(status_database=db)
    job.run(observer=observer, orchestrator=orchestrator())

    status = observer.get_status()
    assert status is not None
    assert set(status["_status_pipeline_uri"].to_pylist()) == {"check@96d2b8dd9a7400ff"}


def test_itl_1554_loading_shared_slots_feeding_the_same_pod(tmp_path: Path) -> None:
    """Load distinct blueprint nodes that feed the same pod from a shared source."""
    db = InMemoryArrowDatabase()
    with PipelineJob(database=db) as job:
        for slot in ("a", "b"):
            total.pod(_source(tmp_path, "dict", slot), label=f"total_{slot}")
    source = _source(tmp_path, "csv", "shared")
    job.bind(sources={"a": source, "b": source})
    job.run()
    path = tmp_path / "job.json"
    job.save(path)

    loaded = PipelineJob.load(path, database=db)
    assert set(loaded.nodes) == set(job.nodes)
    loaded.run(load_only=True)
    # The live run schedules one representative. Both loaded stubs can
    # replay those shared rows from the same stored content identity.
    result = job.total_a.as_table()
    assert result.num_rows > 0
    for name in ("total_a", "total_b"):
        assert loaded.nodes_by_label[name].as_table().equals(result)


@pytest.mark.parametrize("kind", ["equal", "different", "csv"])
def test_slot_setter_refuses_duplicates_and_preserves_bindings(
    tmp_path: Path, kind: str
) -> None:
    first, second = _pair(tmp_path, kind, False)
    job = _job(tmp_path)
    job.nodes_by_label["a"].bound_source = first
    original = job.nodes_by_label["b"].bound_source
    with pytest.raises(
        InconsistentSourceError, match="distinct source objects"
    ) as error:
        job.nodes_by_label["b"].bound_source = second
    assert "slot 'a'" in str(error.value) and "slot 'b'" in str(error.value)
    assert job.nodes_by_label["b"].bound_source is original
    assert job.sources["a"] is first
    assert job.sources["b"] is original
    job.compile()
    assert job.nodes_by_label["a"].bound_source is first
    assert job.nodes_by_label["b"].bound_source is original


def test_slot_setter_same_hash_replacement_blocks_capture_but_runs(
    tmp_path: Path,
) -> None:
    first = _source(tmp_path, "dict", "a")
    replacement = _source(tmp_path, "dict", "a", change=True)
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        total.pod(first, label="first")
    job.nodes_by_label["a"].bound_source = replacement
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured"):
            difference.pod(replacement, label="second")
    assert "second" not in job.nodes_by_label
    assert job.sources["a"] is replacement
    assert job.nodes_by_label["a"].bound_source is replacement
    job.run()
    assert sorted(job.first.as_table()["out"].to_pylist()) == [3, 43]


def test_slot_setter_can_unbind_and_recompile(tmp_path: Path) -> None:
    job = _job(tmp_path)
    job.nodes_by_label["a"].bound_source = None
    assert "a" not in job.sources
    job.compile()
    assert job.nodes_by_label["a"].bound_source is None
    assert job.unbound_sources == ["a"]


@pytest.mark.parametrize("setter", [False, True], ids=["batch_bind", "owned_setter"])
def test_job_binding_refuses_slot_cycles_atomically(
    tmp_path: Path, setter: bool
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode

    job = _job(tmp_path)
    slot_a = cast(SourceJobNode, job.nodes_by_label["a"])
    slot_b = cast(SourceJobNode, job.nodes_by_label["b"])
    original_a, original_b = slot_a.bound_source, slot_b.bound_source
    previous_modified = slot_a.last_modified, slot_b.last_modified
    original_database = job.database

    dependency = "a" if setter else "b"
    with pytest.raises(
        SourceSpecMismatchError, match=rf"slot 'a'.*slot '{dependency}'.*ITL-1559"
    ):
        if setter:
            slot_a.bound_source = slot_a
        else:
            job.bind(
                sources={"a": slot_b, "b": slot_a},
                database=InMemoryArrowDatabase(),
            )

    assert slot_a.bound_source is original_a
    assert slot_b.bound_source is original_b
    assert job.sources["a"] is original_a
    assert job.sources["b"] is original_b
    assert (slot_a.last_modified, slot_b.last_modified) == previous_modified
    assert job.database is original_database


@pytest.mark.parametrize("path", ["standalone_setter", "owned_setter", "batch_bind"])
def test_binding_refuses_projection_over_the_receiving_slot(
    tmp_path: Path, path: str
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns

    job = _job(tmp_path)
    original = job.sources["a"]
    slot = (
        SourceJobNode("a", bound_source=original)
        if path == "standalone_setter"
        else cast(SourceJobNode, job.nodes_by_label["a"])
    )
    view = SelectDataColumns(["x", "y"])(slot)
    before = job.sources

    with pytest.raises(
        SourceSpecMismatchError,
        match=r"slot 'a'.*slot 'a'.*not supported yet.*ITL-1559",
    ):
        if path == "batch_bind":
            job.bind(sources={"b": _shifted_source("replacement", 10), "a": view})
        else:
            slot.bound_source = view

    assert slot.bound_source is original
    assert job.sources == before
    assert slot.run().table.to_pylist() == ROWS
    assert job.nodes_by_label["b"].bound_source is before["b"]


@pytest.mark.parametrize("load_only", [False, True])
@pytest.mark.parametrize(
    "entry", ["sync", "async_orchestrator", "run_async", "slot", "node"]
)
def test_run_refuses_slot_cycle_created_by_upstream_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str, load_only: bool
) -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns

    job = _job(tmp_path)
    slot = cast(SourceJobNode, job.nodes_by_label["a"])
    source = job.sources["a"]
    projection = OperatorJobNode(SelectDataColumns(["x", "y"]), [source])
    job.bind(sources={"a": projection})
    _ = projection.run()
    assert slot.run().table.to_pylist() == ROWS
    projection.upstreams = (slot,)

    def unexpected_check() -> bool:
        pytest.fail("A source was checked before the invalid binding was refused")

    monkeypatch.setattr(job.sources["b"], "check_for_new_data", unexpected_check)
    with pytest.raises(SourceSpecMismatchError, match=r"slot 'a'.*slot 'a'.*ITL-1559"):
        if entry == "run_async":
            _ = asyncio.run(job.run_async(load_only=load_only))
        elif entry == "slot":
            _ = slot.run(load_only=load_only)
        elif entry == "node":
            _ = job.nodes_by_label["result_a"].run(load_only=load_only)
        else:
            orch = (
                AsyncPipelineOrchestrator
                if entry == "async_orchestrator"
                else SyncPipelineOrchestrator
            )
            _ = job.run(orchestrator=orch(), load_only=load_only)

    projection.upstreams = (source,)
    assert slot.bound_source is projection
    assert slot.run().table.to_pylist() == ROWS


def test_standalone_slot_run_refuses_cycle_created_by_upstream_replacement() -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns

    source = _shifted_source("ordinary", 10)
    projection = OperatorJobNode(SelectDataColumns(["x", "y"]), [source])
    slot = SourceJobNode("standalone", bound_source=projection)
    _ = projection.run()
    projection.upstreams = (slot,)
    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'standalone'.*slot 'standalone'.*ITL-1559"
    ):
        _ = slot.run()


@pytest.mark.parametrize(
    "entry",
    ["table", "iteration", "async_iteration", "hash", "head", "preview", "as_source"],
)
def test_standalone_reads_refuse_slot_cycle_created_by_upstream_replacement(
    entry: str,
) -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns

    source = DictSource(
        [{"t": "a", "x": 80}, {"t": "b", "x": 81}],
        source_id="ordinary",
        tag_columns=["t"],
        tag_only_columns=True,
    )
    projection = OperatorJobNode(
        SelectDataColumns(["x"]), [source], pipeline_database=InMemoryArrowDatabase()
    )
    slot = SourceJobNode("a", bound_source=projection)
    projection.upstreams = (slot,)

    async def read_async() -> None:
        _ = [row async for row in slot.async_iter_data()]

    message = r"slot 'a'.*slot 'a'.*ITL-1559.*Pass the underlying source"
    if entry == "preview":
        preview = slot._repr_html_()
        assert re.search(message, preview)
        return
    reads = {
        "table": slot.as_table,
        "iteration": lambda: list(slot.iter_data()),
        "async_iteration": lambda: asyncio.run(read_async()),
        "hash": slot.content_hash,
        "head": slot.head,
        "as_source": projection.as_source,
    }
    with pytest.raises(SourceSpecMismatchError, match=message):
        _ = reads[entry]()


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("entry", ["run", "table", "iteration", "head", "preview"])
def test_live_binding_refuses_foreign_slot_introduced_by_proxy_rebind(
    tmp_path: Path, warm: bool, entry: str
) -> None:
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.sources import CachedSource, DerivedSource

    foreign = _job(tmp_path).nodes_by_label["b"]
    ordinary = DerivedSource(
        _shifted_source("ordinary", 10), source_id="copy", tags_as_data={"t1": "copy"}
    )
    candidate = DerivedSource(
        CachedSource(
            cast(SourceProtocol, foreign), cache_database=InMemoryArrowDatabase()
        ),
        source_id="copy",
        tags_as_data={"t1": "copy"},
    )
    proxy = SourceProxy(
        ordinary.source_id,
        ordinary.content_hash().to_string(),
        ordinary.pipeline_hash().to_string(),
        *ordinary.output_schema(),
    )
    proxy.bind(ordinary)
    outer = DerivedSource(proxy, source_id="outer", tags_as_data={"t2": "other"})
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        _ = total.pod(outer, label="result")
    slot = job.nodes_by_label["outer"]
    if warm:
        assert slot.as_table()["x"].to_pylist() == [11, 13]
        if entry == "run":
            _ = job.run()

    proxy.bind(candidate)
    message = r"slot 'outer'.*slot 'b'.*ITL-1559.*Pass the underlying source"
    if entry == "preview":
        assert re.search(message, slot._repr_html_())
    elif entry == "run":
        for run in (slot.run, job.nodes_by_label["result"].run, job.run):
            with pytest.raises(SourceSpecMismatchError, match=message):
                _ = run()
    else:
        reads = {
            "table": slot.as_table,
            "iteration": lambda: list(slot.iter_data()),
            "head": slot.head,
        }
        with pytest.raises(SourceSpecMismatchError, match=message):
            _ = reads[entry]()


def test_operator_run_cycle_diagnostic_names_the_step_and_remedy() -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns

    source = _shifted_source("ordinary", 10)
    projection = OperatorJobNode(SelectDataColumns(["x"]), [source], label="project")
    projection.upstreams = (projection,)

    with pytest.raises(
        SourceSpecMismatchError,
        match=r"cycle.*'project'.*ITL-1559.*Remove the circular input",
    ):
        _ = projection.run()


def test_warm_operator_read_validates_live_bindings_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Avoid a second validation walk when staleness already checks the operator."""
    from orcapod.pipeline import source_consistency

    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        _ = _source(tmp_path, "dict", "rows").map_data({"x": "value"}, label="mapped")
    _ = job.run()
    mapped = job.nodes_by_label["mapped"]
    validate = source_consistency.require_live_source_bindings
    calls = 0

    def count_validation(streams: Iterable[StreamProtocol]) -> None:
        """Count validations starting at the compiled operator."""
        nonlocal calls
        roots = tuple(streams)
        if len(roots) == 1 and roots[0] is mapped:
            calls += 1
        validate(roots)

    monkeypatch.setattr(
        source_consistency, "require_live_source_bindings", count_validation
    )
    assert mapped.held_row_count() == len(ROWS)
    assert calls == 1


@pytest.mark.parametrize("target", ["proxy", "slot"])
def test_last_modified_and_run_refuse_cycle_through_proxy_delegate(target: str) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.sources import DerivedSource

    source = _shifted_source("ordinary", 10)
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        *source.output_schema(),
    )
    proxy.bind(source)
    derived = DerivedSource(proxy, source_id="copy", tags_as_data={"t1": "copy"})
    slot = SourceJobNode("a", bound_source=derived)
    proxy.bind(proxy)

    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
        _ = (proxy if target == "proxy" else slot).last_modified
    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
        _ = slot.run(load_only=True)
    proxy.bind(source)
    assert slot.last_modified is not None


def test_staleness_refuses_cycle_of_job_operators() -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns

    source = _shifted_source("ordinary", 10)
    projection = OperatorJobNode(SelectDataColumns(["x", "y"]), [source])
    _ = projection.run()
    projection.upstreams = (projection,)
    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
        _ = projection.is_stale
    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
        _ = projection.run()
    projection.upstreams = (source,)
    assert not projection.is_stale


@pytest.mark.parametrize("name", [None, "a"])
@pytest.mark.parametrize("wrapper", ["cache", "projection"])
def test_from_stream_refuses_slot_dependency_before_inferring_name(
    tmp_path: Path, name: str | None, wrapper: str
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns
    from orcapod.sources import CachedSource

    foreign = cast(SourceJobNode, _job(tmp_path).nodes_by_label["b"])
    candidate = (
        CachedSource(
            cast(SourceProtocol, cast(object, foreign)),
            cache_database=InMemoryArrowDatabase(),
        )
        if wrapper == "cache"
        else SelectDataColumns(["x", "y"])(foreign)
    )
    target = r"slot 'a'" if name else r"a source slot"
    with pytest.raises(
        SourceSpecMismatchError,
        match=rf"{target}.*slot 'b'.*ITL-1559.*Pass the underlying source.*as_source\(\)",
    ):
        _ = SourceJobNode.from_stream(candidate, name=name)


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.parametrize("kind", ["direct", "projection", "join", "cached", "derived"])
def test_bind_refuses_other_slots_atomically_and_recompile_preserves_rows(
    tmp_path: Path, kind: str, orchestrator: Orchestrator
) -> None:
    from orcapod.operators import Join, SelectDataColumns
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.sources import CachedSource, DerivedSource

    job = _job(tmp_path, ("a", "b", "c"))
    slot_b, slot_c = job.nodes_by_label["b"], job.nodes_by_label["c"]
    candidate: StreamProtocol = slot_b
    if kind == "projection":
        candidate = SelectDataColumns(["x", "y"])(slot_b)
    elif kind == "join":
        candidate = Join()(
            SelectDataColumns(["x"])(slot_b), SelectDataColumns(["y"])(slot_c)
        )
    elif kind == "cached":
        candidate = CachedSource(
            cast(SourceProtocol, slot_b), cache_database=InMemoryArrowDatabase()
        )
    elif kind == "derived":
        candidate = DerivedSource(
            cast(FunctionJobNode, slot_b),
            source_id="from_slot",
            tags_as_data={"t1": "t"},
        )

    before = job.sources
    with pytest.raises(
        SourceSpecMismatchError,
        match=r"slot 'a'.*slot '[bc]'.*not supported yet.*ITL-1559",
    ):
        job.bind(sources={"c": _shifted_source("replacement", 10), "a": candidate})

    for name, source in before.items():
        assert job.sources[name] is job.nodes_by_label[name].bound_source is source
        assert job.nodes_by_label[name].as_table().to_pylist() == ROWS
    job.compile()
    assert all(
        job.nodes_by_label[name].bound_source is source
        for name, source in before.items()
    )
    job.run(orchestrator=orchestrator())
    assert sorted(job.nodes_by_label["result_a"].as_table()["out"].to_pylist()) == [
        3,
        7,
    ]
    assert sorted(job.nodes_by_label["result_b"].as_table()["out"].to_pylist()) == [
        -1,
        -1,
    ]
    assert sorted(job.nodes_by_label["result_c"].as_table()["out"].to_pylist()) == [
        2,
        12,
    ]


@pytest.mark.parametrize("bound", [False, True])
@pytest.mark.parametrize("path", ["constructor", "from_pipeline", "load"])
def test_initial_bind_refuses_a_foreign_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bound: bool, path: str
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.pipeline import serialization

    other = _job(tmp_path)
    foreign = cast(SourceJobNode, other.nodes_by_label["b"])
    if not bound:
        foreign.bound_source = None
    old_binding = foreign.bound_source
    job = _job(tmp_path)
    match = r"slot 'a'.*slot 'b'.*not supported yet.*ITL-1559"

    if path == "constructor":
        with pytest.raises(SourceSpecMismatchError, match=match):
            SourceJobNode("a", bound_source=foreign)
    elif path == "from_pipeline":
        pipeline = job.as_pipeline()
        with pytest.raises(SourceSpecMismatchError, match=match):
            PipelineJob.from_pipeline(pipeline, sources={"a": foreign})
    else:
        job_path = tmp_path / "job.json"
        job.save(job_path)
        monkeypatch.setattr(
            serialization, "resolve_source_from_config", lambda _config: foreign
        )
        with pytest.raises(SourceSpecMismatchError, match=match):
            PipelineJob.load(job_path)

    assert foreign.bound_source is old_binding
    assert job.nodes_by_label["a"].as_table().to_pylist() == ROWS


@pytest.mark.parametrize("binding", ["constructor", "from_stream", "setter"])
@pytest.mark.filterwarnings("ignore::orcapod.errors.SemiJoinIgnoredColumnWarning")
def test_source_slot_refuses_composite_with_conflicting_roots(
    tmp_path: Path, binding: str
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SemiJoin

    first, second = _pair(tmp_path, "different", False)
    composite = SemiJoin()(first, second, label="matched")
    slot = SourceJobNode.from_stream(first, name="standalone")
    with pytest.raises(
        InconsistentSourceError, match="distinct source objects"
    ) as error:
        if binding == "constructor":
            SourceJobNode("standalone", bound_source=composite)
        elif binding == "from_stream":
            SourceJobNode.from_stream(composite, name="standalone")
        else:
            slot.bound_source = composite
    for part in ("slot 'standalone'", "'matched' input 1", "'matched' input 2"):
        assert part in str(error.value)
    assert slot.bound_source is first


def test_coalesced_captures_release_duplicate_projections(tmp_path: Path) -> None:
    import gc
    from weakref import ref

    source = _source(tmp_path, "dict", "shared")
    graph = Pipeline("retention")

    def capture_projection():
        projection = source.select_data_columns(["x", "y"])
        with graph:
            _ = total.pod(projection, label="step")
        return ref(projection)

    projections = [capture_projection() for _ in range(8)]
    _ = gc.collect()

    assert "step" in graph.nodes_by_label
    assert sum(projection_ref() is not None for projection_ref in projections) <= 2


def test_capture_reports_both_uses_of_slots_with_the_same_name(tmp_path: Path) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode

    first, second = _pair(tmp_path, "different", False)
    left = SourceJobNode.from_stream(first, name="same")
    right = SourceJobNode.from_stream(second, name="same")
    with Pipeline("diagnostics"):
        total.pod(left, label="first")
        with pytest.raises(
            InconsistentSourceError, match="distinct source objects"
        ) as error:
            difference.pod(right, label="second")
    message = str(error.value)
    assert "step 'first'" in message and "step 'second'" in message


def test_plain_derived_collision_only_suggests_reusing_the_object(
    tmp_path: Path,
) -> None:
    job = _job(tmp_path, ("a",))
    job.run()
    first = job.result_a.as_source(source_id="left")
    second = job.result_a.as_source(source_id="right")
    assert first.content_hash() == second.content_hash()
    assert first.source_id != second.source_id

    @function_pod(output_keys="answer")
    def consume(out: int) -> int:
        return out

    with Pipeline("diagnostics"):
        consume.pod(first, label="first")
        with pytest.raises(InconsistentSourceError, match="reuse the object") as error:
            consume.pod(second, label="second")
    assert "source_id" not in str(error.value)


def test_compile_refuses_schema_conflict_introduced_through_live_slot() -> None:
    import pyarrow as pa

    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.sources import ArrowTableSource

    def source(name: str, kind: pa.DataType) -> ArrowTableSource:
        return ArrowTableSource(
            pa.table({"x": pa.array([1], type=kind), "y": [2]}),
            source_id=name,
            infer_nullable=True,
        )

    first = SourceJobNode.from_stream(source("shared", pa.int32()), name="same")
    second = SourceJobNode.from_stream(source("other", pa.int64()), name="same")
    with Pipeline("compile", auto_compile=False) as pipeline:
        total.pod(first, label="first")
        difference.pod(second, label="second")
    second.bound_source = source("shared", pa.int64())
    with pytest.raises(InconsistentSourceError, match="different schemas") as error:
        pipeline.compile()
    assert "step 'first'" in str(error.value) and "step 'second'" in str(error.value)


@pytest.mark.filterwarnings("ignore::orcapod.errors.SemiJoinIgnoredColumnWarning")
def test_source_slot_run_checks_roots_changed_after_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SemiJoin

    first, conflict = _pair(tmp_path, "different", False)
    right = _source(tmp_path, "dict", "other")
    composite = SemiJoin()(first, right, label="matched")
    slot = SourceJobNode.from_stream(composite, name="standalone")
    # Simulate a rewired composite; its original binding uses only plain sources.
    monkeypatch.setattr(composite, "_upstreams", (first, conflict))
    with pytest.raises(InconsistentSourceError, match="distinct source objects"):
        slot.run()


@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_binding_back_the_captured_object_restores_capture_and_rows(
    tmp_path: Path, setter: bool, orchestrator: Orchestrator
) -> None:
    original = _source(tmp_path, "dict", "a")
    another_object = _source(tmp_path, "dict", "a", reverse=True, change=True)
    replacement = _source(tmp_path, "dict", "b", change=True)
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        total.pod(original, label="before")

    # Bind inside an open capture context so the check must run when recording.
    with job:
        _rebind(job, {"a": replacement}, setter)
        for candidate in (replacement, original, another_object):
            with pytest.raises(
                InconsistentSourceError, match="not as captured"
            ) as error:
                difference.pod(candidate, label="refused")
            assert "'a'" in str(error.value)
            assert "ITL-1559" in str(error.value)
            assert "Bind" in str(error.value) and "new job" in str(error.value)
    job.run(orchestrator=orchestrator())
    assert sorted(job.before.as_table()["out"].to_pylist()) == [3, 43]

    _rebind(job, {"a": original}, setter)
    job.compile()
    with job:
        difference.pod(original, label="after")
    job.run(orchestrator=orchestrator())
    assert set(job.nodes_by_label) == {"a", "before", "after"}
    assert sorted(job.before.as_table()["out"].to_pylist()) == [3, 7]
    assert sorted(job.after.as_table()["out"].to_pylist()) == [-1, -1]


WRAPPER_PAIRS = [
    "source-cache",
    "two-caches",
    "nested-cache",
    "two-as-source",
    "two-tag-copies",
    "source-proxy",
    "cache-proxy",
]


@pytest.fixture(params=WRAPPER_PAIRS)
def wrapper_pair(tmp_path: Path, request: pytest.FixtureRequest):
    """Return two same-hash wrappers, one reusable source, and its input column."""
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DerivedSource

    source = _source(tmp_path, "dict", "shared")
    kind = request.param
    if kind == "two-as-source":
        job = _job(tmp_path, ("a",))
        job.run()
        first = job.result_a.as_source()
        return first, job.result_a.as_source(), first, "out"
    if kind == "two-tag-copies":
        first = DerivedSource(
            source, tags_as_data={"t1": "tag_value"}, source_id="copied"
        )
        second = DerivedSource(
            source, tags_as_data={"t1": "tag_value"}, source_id="copied"
        )
        return first, second, first, "x"
    if kind in ("source-proxy", "cache-proxy"):
        cache = source.cached(DeltaTableDatabase(tmp_path / "cache"))
        proxy = CachedSource.from_config(cache.to_config()).cached_source
        assert isinstance(proxy, SourceProxy)
        proxy.bind(source)
        return source if kind == "source-proxy" else cache, proxy, proxy, "x"

    cache = source.cached(InMemoryArrowDatabase())
    if kind == "source-cache":
        return source, cache, cache, "x"
    if kind == "two-caches":
        return cache, source.cached(InMemoryArrowDatabase()), cache, "x"
    return cache, cache.cached(InMemoryArrowDatabase()), cache, "x"


def test_wrapper_pairs_with_one_content_hash_are_refused(wrapper_pair) -> None:
    first, second, _, column = wrapper_pair
    assert first is not second
    assert first.content_hash() == second.content_hash()
    with Pipeline("wrapper_conflict") as graph:
        first.map_data({column: "a"}, label="first")
        with pytest.raises(InconsistentSourceError, match="distinct source objects"):
            second.map_data({column: "b"}, label="second")
    assert "first" in graph.nodes_by_label
    assert "second" not in graph.nodes_by_label


def test_one_wrapper_object_can_be_reused(wrapper_pair) -> None:
    _, _, shared, column = wrapper_pair
    with Pipeline("wrapper_reuse") as graph:
        shared.map_data({column: "a"}, label="first")
        shared.map_data({column: "b"}, label="second")
    assert {"first", "second"} <= graph.nodes_by_label.keys()


@function_pod(output_keys="out")
def increment(x: int) -> int:
    """Increment the selected input."""
    return x + 1


@function_pod(output_keys="doubled")
def double(out: int) -> int:
    """Double the earlier output."""
    return out * 2


@pytest.mark.parametrize("kind", ["select", "join", "function", "cache"])
@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
@pytest.mark.filterwarnings("ignore::orcapod.errors.SemiJoinIgnoredColumnWarning")
def test_rebound_job_refuses_prebuilt_streams_after_recompile(
    tmp_path: Path, kind: str, setter: bool, orchestrator: Orchestrator
) -> None:
    from orcapod.operators import SemiJoin

    original = _source(tmp_path, "dict", "a")
    replacement = _shifted_source("b", 10)
    peer = _source(tmp_path, "dict", "peer")
    original_cache = original.cached(InMemoryArrowDatabase())
    consumer = double if kind == "function" else increment

    def build(prebuilt: bool = False):
        """Build the selected stream over the same original source."""
        if kind == "join":
            return SemiJoin()(original, peer, label="joined")
        if kind == "function":
            return increment.pod(original, label="prepared")
        source = (
            original
            if kind == "select"
            else (
                original.cached(InMemoryArrowDatabase()) if prebuilt else original_cache
            )
        )
        return source.select_data_columns(["x"], label="selected")

    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        recorded = build()
        consumer.pod(recorded, label="before")
    if setter:
        job.nodes_by_label["a"].bound_source = replacement
    else:
        job.bind(sources={"a": replacement})
    job.compile()

    prebuilt = build(prebuilt=True)
    assert (
        prebuilt is not recorded and prebuilt.content_hash() == recorded.content_hash()
    )
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            consumer.pod(prebuilt, label="refused")
        assert "'a'" in str(error.value)
    job.run(orchestrator=orchestrator())
    assert "refused" not in job.nodes_by_label
    column, expected = (
        ("doubled", [24, 28]) if kind == "function" else ("out", [12, 14])
    )
    assert sorted(job.before.as_table()[column].to_pylist()) == expected


@pytest.mark.parametrize(
    "names", [("a", "b"), ("b", "a"), ("a", "b", "c"), ("c", "b", "a")]
)
@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_swapping_or_rotating_slots_blocks_capture_but_preserves_rows(
    names: tuple[str, ...], setter: bool, orchestrator: Orchestrator
) -> None:
    sources = {
        name: _shifted_source(name, 10 * index) for index, name in enumerate(names)
    }
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        for name, source in sources.items():
            total.pod(source, label=f"original_{name}")
    rotated = names[1:] + names[:1]
    _rebind(
        job,
        {slot: sources[name] for slot, name in zip(names, rotated, strict=True)},
        setter,
    )
    job.compile()
    with job:
        for source in reversed(sources.values()):
            with pytest.raises(
                InconsistentSourceError, match="not as captured"
            ) as error:
                difference.pod(source, label="added")
            assert all(repr(name) in str(error.value) for name in names)
    job.run(orchestrator=orchestrator())

    assert "added" not in job.nodes_by_label
    assert set(job.sources) == set(names)
    for index, name in enumerate(names):
        before = job.nodes_by_label[f"original_{name}"]
        offset = 10 * ((index + 1) % len(names))
        assert sorted(before.as_table()["out"].to_pylist()) == [offset + 3, offset + 7]

    restored, *still_changed = names
    _rebind(job, {restored: sources[restored]}, setter)
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            difference.pod(sources[restored], label="added")
        assert repr(restored) not in str(error.value)
        assert all(repr(name) in str(error.value) for name in still_changed)

    _rebind(job, {name: sources[name] for name in still_changed}, setter)
    with job:
        difference.pod(sources[restored], label="added")
    job.run(orchestrator=orchestrator())
    assert sorted(job.added.as_table()["out"].to_pylist()) == [-1, -1]


def test_cached_derived_collision_only_suggests_reusing_the_object(
    tmp_path: Path,
) -> None:
    job = _job(tmp_path, ("a",))
    job.run()
    first = job.result_a.as_source(source_id="left").cached(InMemoryArrowDatabase())
    second = job.result_a.as_source(source_id="right").cached(InMemoryArrowDatabase())
    assert first.content_hash() == second.content_hash()
    assert first.source_id != second.source_id
    with Pipeline("diagnostics"):
        first.map_data({"out": "first_out"}, label="first")
        with pytest.raises(InconsistentSourceError, match="reuse the object") as error:
            second.map_data({"out": "second_out"}, label="second")
    assert "source_id" not in str(error.value)


@pytest.mark.parametrize("setter", [False, True])
def test_recompiling_a_loaded_job_preserves_its_sources_mapping(
    tmp_path: Path, setter: bool
) -> None:
    original = _source(tmp_path, "csv", "a")
    replacement = _source(tmp_path, "csv", "b", change=True)
    db = InMemoryArrowDatabase()
    with PipelineJob(database=db) as job:
        total.pod(original, label="before")
    job.bind(sources={"a": replacement})
    job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=db)
    if setter:
        loaded.nodes_by_label["a"].bound_source = original
    before = loaded.sources

    loaded.compile()

    assert set(loaded.sources) == set(before) == {"a"}
    assert loaded.sources["a"] is before["a"]


@pytest.mark.parametrize("prebuilt", [False, True], ids=["same-pod", "prebuilt"])
@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_rebound_job_refuses_same_pod_or_prebuilt_recapture(
    tmp_path: Path, prebuilt: bool, setter: bool, orchestrator: Orchestrator
) -> None:
    first = _source(tmp_path, "dict", "a")
    second = _shifted_source("b", 10)
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        if prebuilt:
            increment.pod(first.select_data_columns(["x"]), label="original_a")
        else:
            total.pod(first, label="original_a")
        total.pod(second, label="original_b")
    if setter:
        job.nodes_by_label["a"].bound_source = second
        job.nodes_by_label["b"].bound_source = first
    else:
        job.bind(sources={"a": second, "b": first})
    job.compile()

    outside = first.select_data_columns(["x"]) if prebuilt else first
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            if prebuilt:
                outside.map_data({"x": "selected"}, label="refused")
            else:
                total.pod(outside, label="refused")
        assert "'a'" in str(error.value) and "'b'" in str(error.value)

    job.run(orchestrator=orchestrator())
    assert "refused" not in job.nodes_by_label
    assert sorted(job.original_a.as_table()["out"].to_pylist()) == (
        [12, 14] if prebuilt else [13, 17]
    )


@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_unbound_slot_blocks_prebuilt_capture_and_later_binding_still_runs(
    setter: bool, orchestrator: Orchestrator
) -> None:
    original, replacement, later = (
        _shifted_source(name, offset)
        for name, offset in (("a", 0), ("b", 10), ("c", 20))
    )
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        recorded = increment.pod(original, label="before")
    _rebind(job, {"a": replacement}, setter)
    job.nodes_by_label["a"].bound_source = None
    job.compile()

    prebuilt = increment.pod(original)
    assert prebuilt.content_hash() == recorded.content_hash()
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            double.pod(prebuilt, label="refused")
        assert "'a'" in str(error.value)
    _rebind(job, {"a": later}, setter)
    job.compile()
    job.run(orchestrator=orchestrator())
    assert "refused" not in job.nodes_by_label
    assert sorted(job.before.as_table()["out"].to_pylist()) == [22, 24]


@pytest.mark.parametrize("use_slot", [False, True], ids=["composite", "slot"])
@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_current_composite_binding_blocks_capture_but_preserves_rows(
    use_slot: bool, setter: bool, orchestrator: Orchestrator
) -> None:
    first, second, replacement = (
        _shifted_source(name, offset)
        for name, offset in (("a", 0), ("b", 10), ("c", 20))
    )
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        total.pod(first, label="first")
        difference.pod(second, label="second")
    composite = first.select_data_columns(["x", "y"])
    _rebind(job, {"a": replacement, "b": composite}, setter)
    job.compile()

    assert job.sources["b"] is composite
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            product.pod(
                job.nodes_by_label["b"] if use_slot else composite, label="refused"
            )
        assert "'a'" in str(error.value) and "'b'" in str(error.value)
    job.run(orchestrator=orchestrator())
    assert "refused" not in job.nodes_by_label
    assert sorted(job.first.as_table()["out"].to_pylist()) == [23, 27]
    assert sorted(job.second.as_table()["out"].to_pylist()) == [-1, -1]


@pytest.mark.parametrize(
    "wrapped_slot", [False, True], ids=["prebuilt", "source-job-node"]
)
@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
def test_capture_uses_the_binding_of_the_first_compiled_slot(
    wrapped_slot: bool, setter: bool
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode

    source = _shifted_source("a", 0)
    original = source.select_data_columns(["x", "y"])
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        if wrapped_slot:
            foreign = SourceJobNode.from_stream(original, name="slot")
            with pytest.raises(InconsistentSourceError, match="not supported yet"):
                total.pod(foreign, label="borrowed")
        total.pod(original, label="before")
    (name,) = job.sources
    assert job.sources[name] is original

    replacement = source.select_data_columns(["x", "y"])
    assert (
        replacement is not original
        and replacement.content_hash() == original.content_hash()
    )
    _rebind(job, {name: replacement}, setter)
    job.compile()
    with job:
        with pytest.raises(InconsistentSourceError, match="not as captured") as error:
            difference.pod(replacement, label="refused")
        assert repr(name) in str(error.value)

    _rebind(job, {name: original}, setter)
    with job:
        difference.pod(original, label="after")
    job.run()
    assert sorted(job.after.as_table()["out"].to_pylist()) == [-1, -1]


@pytest.mark.parametrize(
    "blocked_index,count", [(0, 2), (1, 2), (0, 3), (1, 3), (2, 3)]
)
@pytest.mark.parametrize("capture", ["function", "operator", "side_effect"])
def test_nested_capture_refusal_leaves_every_job_unchanged(
    blocked_index: int, count: int, capture: str
) -> None:
    from contextlib import ExitStack

    def deliver(x: int, ctx: Any) -> None:
        raise AssertionError("A refused side effect must never run")

    original = _shifted_source("a", 0)
    replacement = _shifted_source("b", 10)
    jobs = [PipelineJob(database=InMemoryArrowDatabase()) for _ in range(count)]
    for job in jobs:
        with job:
            total.pod(original, label="before")
    jobs[blocked_index].bind(sources={"a": replacement})

    with ExitStack() as contexts:
        for job in jobs:
            contexts.enter_context(job)
        with pytest.raises(InconsistentSourceError, match="not as captured"):
            if capture == "function":
                difference.pod(original, label="refused")
            elif capture == "operator":
                original.map_data({"x": "renamed"}, label="refused")
            else:
                tap = side_effect_pod(deliver)
                assert isinstance(tap, SideEffectPod)
                tap.process(original, label="refused")

    for job in jobs:
        assert "refused" not in job.nodes_by_label


@pytest.mark.parametrize("foreign_origin", ["standalone", "other_job"])
@pytest.mark.parametrize(
    "form",
    [
        "direct",
        "hashed",
        "select",
        "function",
        "join",
        "record",
        "invocations",
        "isolated",
    ],
)
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_capture_refuses_foreign_source_slots(
    foreign_origin: str, form: str, orchestrator: Orchestrator
) -> None:
    from orcapod.core.function_pod import FunctionPod
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns, SemiJoin
    from orcapod.pipeline.base import InvocationGraph
    from orcapod.pipeline.pod_invocation import FunctionInvocation

    source = _shifted_source("a", 0)
    if foreign_origin == "standalone":
        slot = SourceJobNode.from_stream(source, name="a")
    else:
        with PipelineJob(database=InMemoryArrowDatabase()) as upstream:
            total.pod(source, label="upstream")
        slot = upstream.nodes_by_label["a"]
        assert isinstance(slot, SourceJobNode)

    original = _shifted_source("kept", 0)
    with PipelineJob(database=InMemoryArrowDatabase()) as receiver:
        total.pod(original, label="kept_result")

    @function_pod(output_keys="scaled")
    def scale(out: int) -> int:
        return out * 10

    prebuilt = {
        "select": lambda: SelectDataColumns(["x", "y"])(slot),
        "function": lambda: total.pod(slot),
        "join": lambda: SemiJoin()(slot, _shifted_source("other", 0)),
    }
    pod = total.pod
    assert isinstance(pod, FunctionPod)
    expected_binding = source
    if form == "record":
        with pytest.raises(InconsistentSourceError, match="not supported yet") as error:
            receiver.record_function_pod_invocation(pod, slot, label="borrowed")
    elif form in {"invocations", "isolated"}:
        invocations = (
            (FunctionInvocation(pod, (slot,), "borrowed"),)
            if form == "invocations"
            else ()
        )
        graph = InvocationGraph(
            invocations=invocations,
            source_streams={slot.content_hash().to_string(): slot},
        )
        with pytest.raises(InconsistentSourceError, match="not supported yet") as error:
            PipelineJob.from_invocations(graph)
    elif form == "hashed":
        mid = total.pod(slot, label="borrowed")
        _ = mid.content_hash()
        expected_binding = _shifted_source("changed", 10)
        slot.bound_source = expected_binding
        with (
            receiver,
            pytest.raises(InconsistentSourceError, match="not supported yet") as error,
        ):
            scale.pod(mid, label="downstream")
    elif form in prebuilt:
        stream = prebuilt[form]()
        with (
            receiver,
            pytest.raises(InconsistentSourceError, match="not supported yet") as error,
        ):
            if form == "function":
                scale.pod(stream, label="borrowed")
            else:
                total.pod(stream, label="borrowed")
    else:
        with (
            receiver,
            pytest.raises(InconsistentSourceError, match="not supported yet") as error,
        ):
            total.pod(slot, label="borrowed")

    assert "'a'" in str(error.value)
    assert "Pass the source itself" in str(error.value)
    assert "as_source()" in str(error.value)
    assert "ITL-1559" in str(error.value)
    assert slot.bound_source is expected_binding
    assert set(receiver.nodes_by_label) == {"kept", "kept_result"}
    receiver.run(orchestrator=orchestrator())
    assert sorted(receiver.kept_result.as_table()["out"].to_pylist()) == [3, 7]


@pytest.mark.parametrize("owner_first", [True, False])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_foreign_slot_refusal_leaves_every_active_job_unchanged(
    owner_first: bool, orchestrator: Orchestrator
) -> None:
    source = _shifted_source("a", 0)
    with PipelineJob(database=InMemoryArrowDatabase()) as owner:
        total.pod(source, label="before")
    with PipelineJob(database=InMemoryArrowDatabase()) as receiver:
        total.pod(source, label="before")
    contexts = (owner, receiver) if owner_first else (receiver, owner)
    with contexts[0], contexts[1]:
        with pytest.raises(InconsistentSourceError, match="not supported yet"):
            product.pod(owner.nodes_by_label["a"], label="borrowed")
    for job in contexts:
        assert set(job.nodes_by_label) == {"a", "before"}
        job.run(orchestrator=orchestrator())
        assert sorted(job.before.as_table()["out"].to_pylist()) == [3, 7]


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_capture_accepts_own_slots_and_another_jobs_stored_results(
    orchestrator: Orchestrator,
) -> None:
    source = _shifted_source("a", 0)
    with PipelineJob(database=InMemoryArrowDatabase()) as upstream:
        total.pod(source, label="before")
    with upstream:
        product.pod(upstream.nodes_by_label["a"], label="own_slot")
    upstream.run(orchestrator=orchestrator())
    assert sorted(upstream.own_slot.as_table()["out"].to_pylist()) == [2, 12]

    @function_pod(output_keys="scaled")
    def scale(out: int) -> int:
        return out * 10

    stored_source = upstream.before.as_source()
    with PipelineJob(database=InMemoryArrowDatabase()) as receiver:
        with pytest.raises(InconsistentSourceError, match="not supported yet"):
            scale.pod(upstream.before, label="borrowed")
        scale.pod(stored_source, label="stored")
    assert "borrowed" not in receiver.nodes_by_label
    receiver.bind(sources={stored_source.source_name: stored_source})
    receiver.run(orchestrator=orchestrator())
    assert sorted(receiver.stored.as_table()["scaled"].to_pylist()) == [30, 70]


@pytest.mark.parametrize("origin", ["standalone", "pipeline", "job_blueprint"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_schema_declaration_gives_each_job_its_own_binding(
    origin: str, orchestrator: Orchestrator
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode, SourceNode

    original = _shifted_source("a", 0)
    if origin == "pipeline":
        with Pipeline("blueprint") as blueprint:
            total.pod(original, label="result")
        declaration = blueprint.nodes_by_label["a"]
    elif origin == "job_blueprint":
        with PipelineJob(database=InMemoryArrowDatabase()) as upstream:
            total.pod(original, label="result")
        declaration = upstream.as_pipeline().nodes["a"]
        assert isinstance(upstream.nodes_by_label["a"], SourceJobNode)
        assert upstream.nodes_by_label["a"].bound_source is original
    else:
        declaration = SourceNode.from_stream(original, name="a")
    assert isinstance(declaration, SourceNode)
    assert not hasattr(declaration, "bound_source")

    with PipelineJob(database=InMemoryArrowDatabase()) as first:
        total.pod(declaration, label="result")
    first_slot = first.nodes_by_label["a"]
    assert isinstance(first_slot, SourceJobNode)
    assert first_slot is not declaration
    assert first_slot.bound_source is None
    first.bind(sources={"a": original})

    with PipelineJob(database=InMemoryArrowDatabase()) as second:
        total.pod(declaration, label="result")
        product.pod(declaration, label="reused")
    second_slot = second.nodes_by_label["a"]
    assert isinstance(second_slot, SourceJobNode)
    assert second_slot is not first_slot
    assert second_slot.bound_source is None
    second_slot.bound_source = _shifted_source("b", 10)

    first.run(orchestrator=orchestrator())
    second.run(orchestrator=orchestrator())
    assert first_slot.bound_source is original
    assert sorted(first.result.as_table()["out"].to_pylist()) == [3, 7]
    assert sorted(second.result.as_table()["out"].to_pylist()) == [13, 17]
    assert sorted(second.reused.as_table()["out"].to_pylist()) == [22, 52]


@pytest.mark.parametrize("wrapper", ["cache", "proxy"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_live_derived_source_refuses_a_wrapped_foreign_slot(
    wrapper: str, orchestrator: Orchestrator
) -> None:
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.protocols.core_protocols import SourceProtocol
    from orcapod.protocols.database_protocols import DatabaseRegistryProtocol
    from orcapod.sources import DerivedSource
    from orcapod.types import Condition

    class SourceSlot(SourceJobNode):
        @property
        def source_id(self) -> str:
            source = self.bound_source
            assert isinstance(source, DictSource)
            return source.source_id

        @property
        def condition(self) -> Condition:
            return Condition()

        @property
        def row_limit(self) -> int | None:
            return None

        def to_config(
            self, db_registry: DatabaseRegistryProtocol | None = None
        ) -> dict[str, Any]:
            source = self.bound_source
            assert isinstance(source, DictSource)
            return source.to_config(db_registry)

        @classmethod
        def from_config(
            cls,
            config: dict[str, Any],
            db_registry: DatabaseRegistryProtocol | None = None,
        ) -> SourceProtocol:
            raise NotImplementedError

    source = _shifted_source("original", 0)
    foreign = SourceSlot.from_stream(source, name="foreign")
    assert isinstance(foreign, SourceProtocol)
    if wrapper == "cache":
        origin = CachedSource(foreign, InMemoryArrowDatabase())
    else:
        proxy = SourceProxy(
            foreign.source_id,
            foreign.content_hash().to_string(),
            foreign.pipeline_hash().to_string(),
            *foreign.output_schema(),
        )
        proxy.bind(foreign)
        origin = proxy
    derived = DerivedSource(origin, tags_as_data={"t1": "copied"}, source_id="tag_copy")

    with PipelineJob(database=InMemoryArrowDatabase()) as receiver:
        total.pod(source, label="kept")
    with receiver:
        with pytest.raises(InconsistentSourceError, match="foreign.*not supported yet"):
            total.pod(derived, label="borrowed")

    assert isinstance(foreign, SourceSlot)
    foreign.bound_source = _shifted_source("original", 10)
    receiver.run(orchestrator=orchestrator())
    assert sorted(receiver.kept.as_table()["out"].to_pylist()) == [3, 7]
    assert set(receiver.nodes_by_label) == {"original", "kept"}


@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_live_derived_source_and_its_source_are_both_capturable(
    orchestrator: Orchestrator,
) -> None:
    from orcapod.sources import DerivedSource

    original = _shifted_source("a", 0)
    derived = DerivedSource(
        original, tags_as_data={"t1": "copied"}, source_id="tag_copy"
    )
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        total.pod(original, label="original")
        product.pod(derived, label="derived")
    job.run(orchestrator=orchestrator())
    assert sorted(job.original.as_table()["out"].to_pylist()) == [3, 7]
    assert sorted(job.derived.as_table()["out"].to_pylist()) == [2, 12]


@pytest.mark.parametrize("setter", [False, True], ids=["bind", "setter"])
@pytest.mark.parametrize("orchestrator", ORCHESTRATORS)
def test_prebuilt_stream_over_own_slot_is_refused_before_rebinding(
    setter: bool, orchestrator: Orchestrator
) -> None:
    from orcapod.operators import SelectDataColumns

    source = _shifted_source("a", 0)
    replacement = _shifted_source("b", 10)
    with PipelineJob(database=InMemoryArrowDatabase()) as job:
        total.pod(source, label="direct")

    slot = job.nodes_by_label["a"]
    prebuilt = SelectDataColumns(["x", "y"])(slot)
    with Pipeline("also_tracking") as outer, job:
        with pytest.raises(
            InconsistentSourceError, match="'a'.*not supported yet"
        ) as error:
            total.pod(prebuilt, label="rejected")
        assert "ITL-1559" in str(error.value)
        assert "inside the job" in str(error.value)

    assert not outer.nodes_by_label
    assert set(job.nodes_by_label) == {"a", "direct"}
    slot = job.nodes_by_label["a"]
    prebuilt_twin = SelectDataColumns(["x", "y"])(slot)
    with job:
        difference.pod(slot, label="own_slot")
        recorded = SelectDataColumns(["x", "y"])(slot)
        total.pod(recorded, label="inside")
        assert prebuilt_twin.content_hash() == recorded.content_hash()
        with pytest.raises(InconsistentSourceError, match="'a'.*not supported yet"):
            total.pod(prebuilt_twin, label="rejected_twin")
    assert {"rejected", "rejected_twin"}.isdisjoint(job.nodes_by_label)

    _rebind(job, {"a": replacement}, setter)
    job.run(orchestrator=orchestrator())
    assert sorted(job.direct.as_table()["out"].to_pylist()) == [13, 17]
    assert sorted(job.inside.as_table()["out"].to_pylist()) == [13, 17]
    assert sorted(job.own_slot.as_table()["out"].to_pylist()) == [9, 9]


@function_pod(output_keys=("x", "y"))
def same_columns(x: int, y: int) -> tuple[int, int]:
    """Return both input columns so stored results fit the original slot."""
    return x, y


def _stored_result_job(
    kind: str, offset: int = 0, *, copy: bool = False
) -> PipelineJob:
    """Materialize an operator or function result with the input column names."""
    from orcapod.types import CacheMode

    from orcapod.sources import DerivedSource

    base = _shifted_source("a", offset)
    source = (
        DerivedSource(base, source_id="a", tags_as_data={"t1": "copy"})
        if copy
        else base
    )
    database = InMemoryArrowDatabase()
    with PipelineJob("stored", database=database) as job:
        if kind == "operator":
            _ = source.select_data_columns(["x", "y"], label="result")
        else:
            _ = same_columns.pod(source, label="result")
    if kind == "operator":
        job.nodes_by_label["result"].attach_databases(
            pipeline_database=database.at("stored"), cache_mode=CacheMode.LOG
        )
    _ = job.run()
    return job


@pytest.mark.parametrize("kind", ["operator", "function"])
@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize("route", ["batch", "setter", "recompiled"])
def test_slot_binding_refuses_its_own_stored_results(
    kind: str, wrapped: bool, route: str
) -> None:
    job = _stored_result_job(kind)
    stored = job.nodes_by_label["result"].as_source()
    source = stored.cached(InMemoryArrowDatabase()) if wrapped else stored
    if route == "recompiled":
        job.compile()
    original = job.sources["a"]

    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'a'.*node 'result'.*ITL-1559"
    ):
        _rebind(job, {"a": source}, setter=route == "setter")

    assert job.nodes_by_label["a"].bound_source is original
    assert job.sources["a"] is original
    assert job.nodes_by_label["a"].as_table()["x"].to_pylist() == [1, 3]


def test_capture_refuses_its_own_stored_results() -> None:
    job = _stored_result_job("operator")
    stored = job.nodes_by_label["result"].as_source()
    with job:
        with pytest.raises(
            SourceSpecMismatchError, match=r"slot .*node 'result'.*ITL-1559"
        ):
            _ = total.pod(stored, label="feedback")

    assert "feedback" not in job.nodes_by_label


@pytest.mark.parametrize(
    "entry", ["sync", "async", "load_only", "slot", "node", "read"]
)
@pytest.mark.parametrize("kind", ["operator", "function"])
def test_own_stored_results_introduced_by_proxy_rebind_are_refused(
    entry: str, kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.sources import DerivedSource

    job = _stored_result_job(kind, copy=True)
    foreign = _stored_result_job(kind, offset=10, copy=True)
    foreign_results = foreign.nodes_by_label["result"].as_source()
    own_results = job.nodes_by_label["result"].as_source()
    proxy = SourceProxy(
        foreign_results.source_id,
        foreign_results.content_hash().to_string(),
        foreign_results.pipeline_hash().to_string(),
        *foreign_results.output_schema(),
    )
    proxy.bind(foreign_results)
    slot = job.nodes_by_label["a"]
    result = job.nodes_by_label["result"]
    wrapped = DerivedSource(proxy, source_id="bridged", tags_as_data={"t1": "copy"})
    job.bind(sources={"a": wrapped})
    _ = job.run()
    assert sorted(result.as_table()["x"].to_pylist()) == [11, 13]

    proxy.bind(own_results)

    def unexpected_check() -> bool:
        pytest.fail("A source was checked before the invalid binding was refused")

    monkeypatch.setattr(wrapped, "check_for_new_data", unexpected_check)
    reads = {
        "sync": job.run,
        "async": lambda: asyncio.run(job.run_async()),
        "load_only": lambda: job.run(load_only=True),
        "slot": slot.run,
        "node": result.run,
        "read": slot.as_table,
    }
    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'a'.*node 'result'.*ITL-1559"
    ):
        _ = reads[entry]()


@pytest.mark.parametrize("read", ["iter_data", "async_iter_data", "held_row_count"])
def test_cold_function_held_reads_refuse_a_slot_cycle(
    tmp_path: Path, read: str
) -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns

    job = _job(tmp_path)
    slot = job.nodes_by_label["a"]
    function = job.nodes_by_label["result_a"]
    projection = OperatorJobNode(SelectDataColumns(["x", "y"]), [job.sources["a"]])
    job.bind(sources={"a": projection})
    projection.upstreams = (slot,)

    async def read_async() -> None:
        _ = [row async for row in function.async_iter_data()]

    with pytest.raises(SourceSpecMismatchError, match=r"slot 'a'.*slot 'a'.*ITL-1559"):
        if read == "iter_data":
            _ = list(function.iter_data())
        elif read == "async_iter_data":
            asyncio.run(read_async())
        else:
            _ = function.held_row_count()


def _feedback_job(name: str, *, copy: bool = False) -> PipelineJob:
    """Build a cold function job whose results fit another job's slot."""
    from orcapod.sources import DerivedSource

    root = _shifted_source(name, 0)
    source = (
        DerivedSource(root, source_id=name, tags_as_data={"t1": "copy"})
        if copy
        else root
    )
    with PipelineJob(name, database=InMemoryArrowDatabase()) as job:
        _ = same_columns.pod(source, label="result")
    return job


def _independent_branches_job() -> PipelineJob:
    """Compile two distinct branches and materialize only the left result."""
    with PipelineJob("branches", database=InMemoryArrowDatabase()) as job:
        _ = same_columns.pod(_shifted_source("a", 0), label="left")
        _ = same_columns.pod(_shifted_source("b", 10), label="right")
    _ = job.nodes_by_label["left"].run()
    return job


@pytest.mark.parametrize(
    "job_first", [False, True], ids=["pipeline-first", "job-first"]
)
@pytest.mark.parametrize("cached", [False, True], ids=["direct", "cached"])
def test_transitive_stored_result_capture_leaves_active_graphs_unchanged(
    job_first: bool, cached: bool
) -> None:
    job = _independent_branches_job()
    other = _feedback_job("other")
    other.bind(sources={"other": job.nodes_by_label["left"].as_source()})
    _ = other.run()
    stored = other.nodes_by_label["result"].as_source()
    source = stored.cached(InMemoryArrowDatabase()) if cached else stored
    with Pipeline("outer", auto_compile=False) as outer:
        _ = total.pod(_shifted_source("outer", 0), label="kept")
    outer.compile()

    def public_state(pipeline: Pipeline | PipelineJob) -> tuple[object, ...]:
        """Snapshot public topology, compiled nodes and registered sources."""
        invocations = pipeline.to_invocations()
        return (
            tuple(pipeline.graph.nodes),
            tuple(pipeline.graph.edges),
            {label: id(node) for label, node in pipeline.nodes.items()},
            tuple(invocations.source_streams),
            tuple(invocation.label for invocation in invocations.invocations),
        )

    before = [public_state(pipeline) for pipeline in (job, other, outer)]
    bindings = [
        {name: id(source) for name, source in j.sources.items()} for j in (job, other)
    ]
    first, second = (job, outer) if job_first else (outer, job)
    with first, second:
        with pytest.raises(
            SourceSpecMismatchError, match=r"slot .*node 'left'.*ITL-1559"
        ):
            _ = total.pod(source, label="feedback")
        assert [public_state(pipeline) for pipeline in (job, other, outer)] == before
        assert [
            {name: id(source) for name, source in j.sources.items()}
            for j in (job, other)
        ] == bindings

    outer.compile()
    assert set(outer.nodes_by_label) == {"outer", "kept"}
    assert set(job.nodes_by_label) == {"a", "b", "left", "right"}


@pytest.mark.parametrize("setter", [False, True], ids=["batch", "setter"])
def test_slot_binding_refuses_acyclic_stored_results_from_its_own_job(
    setter: bool,
) -> None:
    job = _independent_branches_job()
    other = _feedback_job("other")
    other.bind(sources={"other": job.nodes_by_label["left"].as_source()})
    _ = other.run()
    original = job.sources["b"]

    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'b'.*node 'left'.*ITL-1559"
    ):
        _rebind(job, {"b": other.nodes_by_label["result"].as_source()}, setter=setter)

    assert job.sources["b"] is original
    assert job.nodes_by_label["b"].bound_source is original


@pytest.mark.parametrize("entry", ["run", "run_async", "load_only"])
def test_run_refuses_acyclic_stored_results_after_other_job_rebinds(
    entry: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = _independent_branches_job()
    other = _feedback_job("other")
    _ = other.run()
    stored = other.nodes_by_label["result"].as_source()
    job.bind(sources={"b": stored})
    other.bind(sources={"other": job.nodes_by_label["left"].as_source()})

    def unexpected_check() -> bool:
        pytest.fail("A source was checked before the invalid binding was refused")

    monkeypatch.setattr(stored, "check_for_new_data", unexpected_check)
    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'b'.*node 'left'.*ITL-1559"
    ):
        if entry == "run_async":
            _ = asyncio.run(job.run_async())
        else:
            _ = job.run(load_only=entry == "load_only")


@pytest.mark.parametrize("read", ["iter_data", "async_iter_data", "held_row_count"])
def test_cold_side_effect_held_reads_refuse_rebound_stored_results(
    tmp_path: Path, read: str
) -> None:
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import CachedSource, DerivedSource

    @side_effect_pod
    def deliver(x: int, y: int) -> None:
        pytest.fail("Reading a side-effect node must never deliver")

    assert isinstance(deliver, SideEffectPod)
    root = DerivedSource(
        _shifted_source("a", 0), source_id="a", tags_as_data={"t1": "copy"}
    )
    with PipelineJob("with_effect", database=InMemoryArrowDatabase()) as job:
        _ = same_columns.pod(root, label="result")
        _ = deliver.process(root, label="deliver")
    foreign = _feedback_job("a", copy=True)
    own_rows = job.nodes_by_label["result"].as_source()
    foreign_rows = foreign.nodes_by_label["result"].as_source()
    disk = foreign_rows.cached(DeltaTableDatabase(tmp_path / "cache"))
    restored = CachedSource.from_config(disk.to_config())
    proxy = restored.cached_source
    assert isinstance(proxy, SourceProxy)
    proxy.bind(foreign_rows)
    source = DerivedSource(proxy, source_id="outer", tags_as_data={"t1": "copy"})
    job.bind(sources={"a": source})
    node = job.nodes_by_label["deliver"]
    assert node.held_row_count() == 0
    proxy.bind(own_rows)

    async def read_async() -> None:
        _ = [row async for row in node.async_iter_data()]

    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'a'.*node 'result'.*ITL-1559"
    ):
        if read == "iter_data":
            _ = list(node.iter_data())
        elif read == "async_iter_data":
            asyncio.run(read_async())
        else:
            _ = node.held_row_count()


@pytest.mark.parametrize("setter", [False, True], ids=["batch", "setter"])
@pytest.mark.parametrize("chain", [False, True], ids=["mutual", "three_jobs"])
def test_stored_result_bindings_refuse_cross_job_feedback(
    setter: bool, chain: bool
) -> None:
    left, right = _feedback_job("left"), _feedback_job("right")
    left_rows = left.nodes_by_label["result"].as_source()
    right_rows = right.nodes_by_label["result"].as_source()
    middle = _feedback_job("middle") if chain else None
    if middle is None:
        left.bind(sources={"left": right_rows})
    else:
        middle_rows = middle.nodes_by_label["result"].as_source()
        middle.bind(sources={"middle": right_rows})
        left.bind(sources={"left": middle_rows.cached(InMemoryArrowDatabase())})
    assert left.nodes_by_label["left"].as_table().num_rows == 0
    right_source = right.sources["right"]

    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559") as error:
        _rebind(right, {"right": left_rows}, setter=setter)

    assert "'left'" in str(error.value) and "'right'" in str(error.value)
    if chain:
        assert "'middle'" in str(error.value)
    assert right.sources["right"] is right_source
    assert right.nodes_by_label["right"].bound_source is right_source
    assert left.nodes_by_label["left"].as_table().num_rows == 0


@pytest.mark.parametrize(
    "entry",
    [
        "run",
        "run_async",
        "load_only",
        "node_run",
        "slot_table",
        "node_table",
        "derived_table",
        "derived_head",
        "node_head",
        "staleness",
        "current",
        "preview",
    ],
)
def test_reads_refuse_stored_result_feedback_introduced_by_proxy(entry: str) -> None:
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.sources import DerivedSource

    left, right, independent = (
        _feedback_job(name, copy=True) for name in ("left", "right", "left")
    )
    result = left.nodes_by_label["result"]
    left_rows = result.as_source()
    independent_rows = independent.nodes_by_label["result"].as_source()
    right_rows = right.nodes_by_label["result"].as_source()
    proxy = SourceProxy(
        independent_rows.source_id,
        independent_rows.content_hash().to_string(),
        independent_rows.pipeline_hash().to_string(),
        *independent_rows.output_schema(),
    )
    proxy.bind(independent_rows)
    left.bind(
        sources={
            "left": DerivedSource(
                right_rows, source_id="read_right", tags_as_data={"t1": "copy"}
            )
        }
    )
    right.bind(
        sources={
            "right": DerivedSource(
                proxy, source_id="read_left", tags_as_data={"t1": "copy"}
            )
        }
    )
    proxy.bind(left_rows)

    if entry == "preview":
        message = result._repr_html_()
    else:
        reads = {
            "run": left.run,
            "run_async": lambda: asyncio.run(left.run_async()),
            "load_only": lambda: left.run(load_only=True),
            "node_run": result.run,
            "slot_table": left.nodes_by_label["left"].as_table,
            "node_table": result.as_table,
            "derived_table": left_rows.as_table,
            "derived_head": left_rows.head,
            "node_head": result.head,
            "staleness": lambda: result.is_stale,
            "current": result.holds_current_run,
        }
        with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559") as error:
            _ = reads[entry]()
        message = str(error.value)
    assert "'left'" in message and "'right'" in message
    assert "cycle" in message and "ITL-1559" in message


@pytest.mark.parametrize("cached", [False, True], ids=["delegate", "cache"])
@pytest.mark.parametrize("late", [False, True], ids=["capture", "compile"])
def test_pipeline_refuses_a_proxy_cycle(cached: bool, late: bool) -> None:
    from orcapod.core.sources.source_proxy import SourceProxy

    source = _shifted_source("input", 0)
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        *source.output_schema(),
    )
    circular = proxy.cached(InMemoryArrowDatabase()) if cached else proxy
    graph = Pipeline("cycle")
    if late:
        with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"), graph:
            _ = total.pod(proxy, label="result")
            proxy.bind(circular)
    else:
        proxy.bind(circular)
        with graph:
            with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
                _ = total.pod(proxy, label="result")
        assert "result" not in graph.nodes_by_label


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="Reassigning operator inputs can leave stale held rows on direct reads (ITL-1586).",
)
def test_rewired_operator_slot_does_not_read_stale_rows_from_same_hash_roots() -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SemiJoin

    first, other, conflict = (
        DictSource(
            [{"t": tag, "x": value}],
            source_id=name,
            tag_columns=["t"],
            tag_only_columns=True,
        )
        for name, tag, value in [("same", "a", 1), ("other", "a", 2), ("same", "b", 3)]
    )
    assert first.content_hash() == conflict.content_hash()
    operator = OperatorJobNode(
        SemiJoin(),
        [first, other],
        label="op",
        pipeline_database=InMemoryArrowDatabase(),
    )
    slot = SourceJobNode.from_stream(operator, name="slot")
    _ = operator.run()
    assert slot.as_table().to_pylist() == [{"t": "a", "x": 1}]

    operator.upstreams = (first, conflict)
    for run in (slot.run, operator.run):
        with pytest.raises(InconsistentSourceError, match=r"input 1.*input 2"):
            _ = run()
    try:
        rows = slot.as_table().to_pylist()
    except InconsistentSourceError:
        return
    assert rows == []
