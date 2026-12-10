"""The ephemeral switch for a function's results (ITL-2184).

``pod(stream, ephemeral=True)``, where the step is recorded, holds the step's new
results for the session in the job's ephemeral database instead of storing them. The
flag is saved with the pipeline, enters no hash, identity or stored path, and every
misconfiguration is refused when the step is recorded or the job is built, never
mid-run.
"""

from __future__ import annotations

import asyncio
import json
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.core.function_pod import FallThroughPod, FunctionPod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.operators import Join
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator
from orcapod.sources import DictSource

ORCHESTRATORS: dict[str, Callable[[], Any]] = {
    "sync": SyncPipelineOrchestrator,
    "async": AsyncPipelineOrchestrator,
}

CALLS: dict[str, int] = {}


def _count(name: str) -> None:
    CALLS[name] = CALLS.get(name, 0) + 1


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    _count("double")
    return 2 * x


@function_pod(output_keys="shifted")
def shift(doubled: int, w: int) -> int:
    _count("shift")
    return doubled + w


@function_pod(output_keys="total")
def total(shifted: int) -> int:
    _count("total")
    return shifted + 100


def _source() -> DictSource:
    """Two tag columns and two data columns."""
    return DictSource(
        data=[
            {"unit": "u1", "trial": 1, "x": 1, "w": 10},
            {"unit": "u1", "trial": 2, "x": 2, "w": 20},
            {"unit": "u2", "trial": 1, "x": 3, "w": 30},
        ],
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id="rows",
    )


# The labels of the three steps and which of them are ephemeral; each arrangement
# is recorded in the step order given, so two arrangements record the same graph in
# two orders.
ARRANGEMENTS = {
    "first_two": {"double": True, "shift": True, "total": False},
    "outer_two": {"double": True, "shift": False, "total": True},
    "last_two": {"double": False, "shift": True, "total": True},
}


def _record(flags: dict[str, bool], *, reverse_branches: bool = False) -> None:
    """Record ``double -> shift -> total`` inside an active job or pipeline.

    ``shift`` reads ``w`` from the source beside ``double``'s output, through a join
    whose arguments are given in either order.
    """
    source = _source()
    doubled = double.pod(source, label="double", ephemeral=flags["double"])
    weights = source.select_data_columns(["w"])
    joined = Join()(weights, doubled) if reverse_branches else Join()(doubled, weights)
    shifted = shift.pod(joined, label="shift", ephemeral=flags["shift"])
    total.pod(shifted, label="total", ephemeral=flags["total"])


def _job(
    database: Any, flags: dict[str, bool], *, reverse_branches: bool = False
) -> PipelineJob:
    job = PipelineJob(name="ephemeral_switch", database=database)
    with job:
        _record(flags, reverse_branches=reverse_branches)
    return job


def _run(job: PipelineJob, orchestrator: str, **kwargs: Any) -> Any:
    if orchestrator == "async":
        return asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(), **kwargs)
        )
    return job.run(orchestrator=SyncPipelineOrchestrator(), **kwargs)


def _rows(job: PipelineJob, label: str) -> list[dict[str, Any]]:
    return sorted(
        job.nodes[label].as_table().to_pylist(),
        key=lambda row: (row["unit"], row["trial"]),
    )


def _result_tables(database: Any) -> set[tuple[str, ...]]:
    """The result tables a database holds, relative to the job's result location."""
    return {
        path[2:] if path[:2] == ("ephemeral_switch", "_result") else path
        for path in database.list_table_paths()
        if path[-1] == "rdb_v1"
    }


def _pipeline_tables(database: Any) -> set[tuple[str, ...]]:
    return {path for path in database.list_table_paths() if path[-1] == "pdb_v2"}


EXPECTED_TOTAL = [
    {"unit": "u1", "trial": 1, "total": 112},
    {"unit": "u1", "trial": 2, "total": 124},
    {"unit": "u2", "trial": 1, "total": 136},
]


# ---------------------------------------------------------------------------
# Several pods, several orders, sync and async
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
@pytest.mark.parametrize("reverse_branches", [False, True])
def test_two_ephemeral_steps_and_one_persistent(
    orchestrator: str, arrangement: str, reverse_branches: bool
) -> None:
    """Each ephemeral step's results are in the job's ephemeral database only, each
    persistent step's in the job's database only, and the outputs are unchanged."""
    flags = ARRANGEMENTS[arrangement]
    database = InMemoryArrowDatabase()
    job = _job(database, flags, reverse_branches=reverse_branches)
    assert {label: job.nodes[label].ephemeral for label in flags} == flags

    assert _run(job, orchestrator).ok
    assert [
        {k: row[k] for k in ("unit", "trial", "total")} for row in _rows(job, "total")
    ] == EXPECTED_TOTAL

    ephemeral = job.ephemeral_database
    assert isinstance(ephemeral, InMemoryArrowDatabase)
    stored = _result_tables(database)
    held = _result_tables(ephemeral)
    for label, is_ephemeral in flags.items():
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        path = node.node_uri[0]
        assert any(p[0] == path for p in held) is is_ephemeral, label
        assert any(p[0] == path for p in stored) is not is_ephemeral, label
    # Every step, ephemeral or not, records its pipeline rows in the job's database.
    assert len(_pipeline_tables(database)) == 3


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_the_flag_moves_no_hash_identity_or_stored_path(orchestrator: str) -> None:
    """Switching the flag on any step, in any arrangement, changes no node's content,
    pipeline or node hash, uri or identity path, and no stored table's path."""
    plain = {"double": False, "shift": False, "total": False}
    plain_db = InMemoryArrowDatabase()
    reference = _job(plain_db, plain)
    assert _run(reference, orchestrator).ok

    def identities(job: PipelineJob) -> dict[str, tuple[Any, ...]]:
        out: dict[str, tuple[Any, ...]] = {}
        for label in plain:
            node = job.nodes[label]
            assert isinstance(node, FunctionJobNode)
            out[label] = (
                node.content_hash().to_string(),
                node.pipeline_hash().to_string(),
                node.node_hash().to_string(),
                node.node_uri,
                node.node_identity_path,
            )
        return out

    expected = identities(reference)
    for reverse_branches in (False, True):
        for flags in ARRANGEMENTS.values():
            database = InMemoryArrowDatabase()
            job = _job(database, flags, reverse_branches=reverse_branches)
            assert identities(job) == expected
            assert _run(job, orchestrator).ok
            assert job.ephemeral_database is not None
            # The tables the flag moves are moved whole, at the same path.
            assert _pipeline_tables(database) == _pipeline_tables(plain_db)
            assert _result_tables(database) | _result_tables(
                job.ephemeral_database
            ) == _result_tables(plain_db)
            # The blueprint carries the same identities.
            assert {
                label: (node.pipeline_hash().to_string(), node.node_hash().to_string())
                for label, node in job.pipeline.nodes.items()
            } == {
                label: (node.pipeline_hash().to_string(), node.node_hash().to_string())
                for label, node in reference.pipeline.nodes.items()
            }


# ---------------------------------------------------------------------------
# The default ephemeral database
# ---------------------------------------------------------------------------


def test_no_ephemeral_step_makes_no_ephemeral_database() -> None:
    job = _job(
        InMemoryArrowDatabase(), {"double": False, "shift": False, "total": False}
    )
    assert job.ephemeral_database is None
    assert job.run().ok
    assert job.ephemeral_database is None


def test_the_job_makes_one_ephemeral_database_shared_by_its_nodes() -> None:
    job = _job(InMemoryArrowDatabase(), ARRANGEMENTS["outer_two"])
    default = job.ephemeral_database
    assert isinstance(default, InMemoryArrowDatabase)
    for label in ARRANGEMENTS["outer_two"]:
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is default


@pytest.mark.parametrize("when", ["before_compile", "after_compile"])
def test_set_ephemeral_database_replaces_the_default(tmp_path: Path, when: str) -> None:
    given = DeltaTableDatabase(tmp_path / "ephemeral")
    flags = ARRANGEMENTS["first_two"]
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    if when == "before_compile":
        job.set_ephemeral_database(given)
    with job:
        _record(flags)
    if when == "after_compile":
        job.set_ephemeral_database(given)
    assert job.ephemeral_database is given
    assert job.run().ok
    given.flush()
    held = _result_tables(DeltaTableDatabase(tmp_path / "ephemeral"))
    assert {path[0] for path in held} == {
        job.nodes[label].node_uri[0]
        for label, is_ephemeral in flags.items()
        if is_ephemeral
    }


def test_the_ephemeral_database_survives_a_recompile() -> None:
    """A step added later compiles the job again: the session's results stay."""
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    source = _source()
    with job:
        doubled = double.pod(source, label="double", ephemeral=True)
    default = job.ephemeral_database
    assert job.run().ok
    with job:
        shift.pod(Join()(doubled, source.select_data_columns(["w"])), label="shift")
    assert job.ephemeral_database is default
    for label in ("double", "shift"):
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is default
    CALLS.clear()
    assert job.run().ok
    assert CALLS.get("double", 0) == 0  # held for the session, not recomputed


# ---------------------------------------------------------------------------
# Refusals: at the call or when the job is built, never mid-run
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("form", ["call", "process", "fall_through", "cached"])
def test_ephemeral_outside_a_recording_is_refused(form: str) -> None:
    from orcapod.core.cached_function_pod import CachedFunctionPod

    pod = double.pod
    assert isinstance(pod, FunctionPod)
    source = _source()
    with pytest.raises(ValueError, match="recorded in a job or pipeline"):
        if form == "call":
            pod(source, ephemeral=True)
        elif form == "process":
            pod.process(source, ephemeral=True)
        elif form == "fall_through":
            FallThroughPod(pod, ()).process(source, ephemeral=True)
        else:
            CachedFunctionPod(pod, result_database=InMemoryArrowDatabase()).process(
                source, ephemeral=True
            )
    # Without the flag the same call works.
    assert pod(source).as_table().num_rows == 3


@function_pod(output_keys="sent", ctx_arg="ctx")
def notify(w: int, ctx: Any) -> int:
    return w


@pytest.mark.parametrize("form", ["call", "process"])
def test_a_context_taking_function_cannot_be_ephemeral(form: str) -> None:
    """Refused at the call, before the automatic select is recorded."""
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with job:
            source = _source()
            with pytest.raises(ValueError, match="invocation context"):
                if form == "call":
                    notify.pod(source, label="notify", ephemeral=True)
                else:
                    # Refused before the input is checked.
                    notify.pod.process(source, label="notify", ephemeral=True)
            double.pod(source, label="double")
    # Only ``double``'s own select of ``x`` is recorded: neither ``notify`` nor a
    # select of ``w`` for it.
    assert sorted(job.nodes) == ["SelectDataColumns", "double", "rows"]
    select = job.nodes["SelectDataColumns"]
    assert list(select.output_schema()[1]) == ["x"]


@pytest.mark.parametrize("first", [True, False])
def test_one_step_recorded_with_two_flags_is_refused(first: bool) -> None:
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    with job:
        source = _source()
        double.pod(source, label="double", ephemeral=first)
        with pytest.raises(ValueError, match="already recorded with ephemeral"):
            double.pod(source, label="double", ephemeral=not first)
        # The same flag again is the same step.
        double.pod(source, label="double", ephemeral=first)
    assert job.nodes["double"].ephemeral is first


def test_detaching_the_database_of_an_ephemeral_job_is_refused() -> None:
    job = _job(InMemoryArrowDatabase(), ARRANGEMENTS["last_two"])
    default = job.ephemeral_database
    with pytest.raises(ValueError, match=r"\['shift', 'total'\] are ephemeral"):
        job.set_ephemeral_database(None)
    assert job.ephemeral_database is default
    for label in ARRANGEMENTS["last_two"]:
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is default


def test_detaching_the_database_of_a_job_without_ephemeral_steps_is_allowed() -> None:
    job = _job(
        InMemoryArrowDatabase(), {"double": False, "shift": False, "total": False}
    )
    job.set_ephemeral_database(InMemoryArrowDatabase())
    job.set_ephemeral_database(None)
    assert job.ephemeral_database is None
    assert job.run().ok


# ---------------------------------------------------------------------------
# Saved form, blueprints and later sessions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_a_saved_job_keeps_every_flag(tmp_path: Path, arrangement: str) -> None:
    flags = ARRANGEMENTS[arrangement]
    database = DeltaTableDatabase(tmp_path / "store")
    job = _job(database, flags)
    assert job.run().ok
    path = tmp_path / "job.json"
    job.save(path)

    saved = json.loads(path.read_text())["pipeline"]["nodes"]
    written = {
        node["label"]: node["ephemeral"]
        for node in saved.values()
        if node["node_type"] == "function"
    }
    assert written == flags  # every function node, true or false

    loaded = PipelineJob.load(path, database=DeltaTableDatabase(tmp_path / "store"))
    assert {label: loaded.nodes[label].ephemeral for label in flags} == flags
    assert loaded.ephemeral_database is not None  # a new session's own
    assert loaded.ephemeral_database is not job.ephemeral_database
    # A read-only view loads the same file (it shows saved results as sources).
    view = PipelineJob.load(path, read_only=True)
    assert set(flags) <= set(view.nodes)
    blueprint_path = tmp_path / "pipeline.json"
    job.pipeline.save(blueprint_path)
    blueprint = Pipeline.load(blueprint_path)
    assert {label: blueprint.nodes[label].ephemeral for label in flags} == flags

    # Saving the loaded job again writes the same flags.
    again = tmp_path / "again.json"
    loaded.save(again)
    resaved = json.loads(again.read_text())["pipeline"]["nodes"]
    assert {
        node["label"]: node["ephemeral"]
        for node in resaved.values()
        if node["node_type"] == "function"
    } == flags


@pytest.mark.parametrize("loader", ["job", "read_only", "pipeline"])
def test_a_saved_function_node_without_the_flag_is_refused(
    tmp_path: Path, loader: str
) -> None:
    job = _job(DeltaTableDatabase(tmp_path / "store"), ARRANGEMENTS["first_two"])
    path = tmp_path / "job.json"
    if loader == "pipeline":
        job.pipeline.save(path)
    else:
        job.save(path)
    document = json.loads(path.read_text())
    nodes = (document if loader == "pipeline" else document["pipeline"])["nodes"]
    for node in nodes.values():
        if node["label"] == "shift":
            del node["ephemeral"]
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="missing the required 'ephemeral'"):
        if loader == "job":
            PipelineJob.load(path)
        elif loader == "read_only":
            PipelineJob.load(path, read_only=True)
        else:
            Pipeline.load(path)


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_blueprint_carries_the_flags_into_its_jobs(orchestrator: str) -> None:
    flags = ARRANGEMENTS["outer_two"]
    pipeline = Pipeline(name="ephemeral_switch")
    with pipeline:
        _record(flags)
    assert {label: pipeline.nodes[label].ephemeral for label in flags} == flags
    database = InMemoryArrowDatabase()
    job = PipelineJob.from_pipeline(
        pipeline, database=database, sources={"rows": _source()}
    )
    assert {label: job.nodes[label].ephemeral for label in flags} == flags
    assert _run(job, orchestrator).ok
    assert job.ephemeral_database is not None
    assert {path[0] for path in _result_tables(job.ephemeral_database)} == {
        job.nodes[label].node_uri[0] for label, e in flags.items() if e
    }


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_later_session_has_the_pipeline_rows_but_not_the_results(
    orchestrator: str,
) -> None:
    """A second job over the same database is a later session: the ephemeral steps'
    pipeline rows are there, their results are not, and the persistent step's stored
    results still serve its rows."""
    flags = ARRANGEMENTS["first_two"]
    database = InMemoryArrowDatabase()
    first = _job(database, flags)
    assert _run(first, orchestrator).ok
    expected = _rows(first, "total")

    later = _job(database, flags)
    assert later.ephemeral_database is not first.ephemeral_database
    assert _result_tables(later.ephemeral_database) == set()
    CALLS.clear()
    assert _run(later, orchestrator).ok
    assert _rows(later, "total") == expected
    assert CALLS.get("total", 0) == 0  # the persistent step's stored results serve


@pytest.mark.parametrize("label", ["double", "total"])
def test_a_stored_result_source_saves_the_flag_of_its_node(
    tmp_path: Path, label: str
) -> None:
    """``node.as_source()`` saves its node's descriptor with the flag; a saved
    descriptor without it is refused when the source config is saved again."""
    from orcapod.pipeline.stored_source import (
        InvalidStoredNodeError,
        stored_node_config_for_resave,
    )

    flags = ARRANGEMENTS["first_two"]
    job = _job(DeltaTableDatabase(tmp_path / "store"), flags)
    assert job.run().ok
    config = job.nodes[label].as_source().to_config()
    stored = config["stored_node"]
    assert stored["node"]["ephemeral"] is flags[label]
    assert stored_node_config_for_resave(stored) is not None

    del stored["node"]["ephemeral"]
    with pytest.raises(InvalidStoredNodeError):
        stored_node_config_for_resave(stored)


# ---------------------------------------------------------------------------
# Review findings on the spec (CodeRabbit, PR 745)
# ---------------------------------------------------------------------------


@function_pod(output_keys="doubled", result_database=InMemoryArrowDatabase())
def double_with_result_database(x: int) -> int:
    return 2 * x


@function_pod(output_keys="doubled", pod_cache_database=InMemoryArrowDatabase())
def double_with_pod_cache(x: int) -> int:
    return 2 * x


OWN_DATABASE_POD_KINDS = ["result_database", "pod_cache_database", "cached_pod"]


def _own_database_pod(kind: str) -> Any:
    from orcapod.core.cached_function_pod import CachedFunctionPod

    if kind == "result_database":
        return double_with_result_database.pod
    if kind == "pod_cache_database":
        return double_with_pod_cache.pod
    pod = double.pod
    assert isinstance(pod, FunctionPod)
    return CachedFunctionPod(pod, result_database=InMemoryArrowDatabase())


OWN_DATABASE_REFUSAL = "declares its own result database"


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("kind", OWN_DATABASE_POD_KINDS)
@pytest.mark.parametrize("position", ["first", "middle", "last"])
def test_an_ephemeral_step_whose_pod_declares_its_own_database_is_refused(
    orchestrator: str, kind: str, position: str
) -> None:
    """Refused at the call, among other ephemeral and persistent steps recorded
    before and after it (developer decision ITL-2184-FUNCTION-DB); the steps that
    were accepted run unchanged."""
    offending = _own_database_pod(kind)
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    source = _source()

    def offend() -> None:
        with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL):
            offending(source, label="offending", ephemeral=True)

    with job:
        if position == "first":
            offend()
        doubled = double.pod(source, label="double", ephemeral=True)
        if position == "middle":
            offend()
        joined = Join()(doubled, source.select_data_columns(["w"]))
        shifted = shift.pod(joined, label="shift")
        total.pod(shifted, label="total", ephemeral=True)
        if position == "last":
            offend()
    assert "offending" not in job.nodes
    assert {
        label: job.nodes[label].ephemeral for label in ("double", "shift", "total")
    } == {
        "double": True,
        "shift": False,
        "total": True,
    }
    assert _run(job, orchestrator).ok
    assert [
        {k: row[k] for k in ("unit", "trial", "total")} for row in _rows(job, "total")
    ] == EXPECTED_TOTAL


@pytest.mark.parametrize("kind", OWN_DATABASE_POD_KINDS)
@pytest.mark.parametrize("form", ["call", "process"])
def test_own_database_refusal_in_a_blueprint_and_without_the_flag(
    kind: str, form: str
) -> None:
    offending = _own_database_pod(kind)
    pipeline = Pipeline(name="ephemeral_switch")
    with pipeline:
        source = _source()
        with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL):
            if form == "call":
                offending(source, label="offending", ephemeral=True)
            else:
                offending.process(
                    source.select_data_columns(["x"]), label="offending", ephemeral=True
                )
        # The same pod, not ephemeral, is accepted: its own database is its choice.
        offending(source, label="offending")
    assert pipeline.nodes["offending"].ephemeral is False


@pytest.mark.parametrize("kind", OWN_DATABASE_POD_KINDS)
def test_own_database_refusal_when_a_node_is_built(kind: str) -> None:
    """The node refuses it too, so compile and load paths cannot bypass the call."""
    with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL):
        FunctionJobNode(
            function_pod=_own_database_pod(kind),
            input_stream=_source().select_data_columns(["x"]),
            pipeline_database=InMemoryArrowDatabase(),
            ephemeral=True,
        )


def test_a_given_ephemeral_database_outlives_the_job() -> None:
    """Only the default ends with the job; a given database keeps what it holds."""
    given = InMemoryArrowDatabase()
    job = _job(InMemoryArrowDatabase(), ARRANGEMENTS["first_two"])
    job.set_ephemeral_database(given)
    assert job.run().ok
    held = _result_tables(given)
    del job
    assert len(held) == 2
    assert _result_tables(given) == held


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_load_only_run_in_a_later_session_loads_nothing_for_an_ephemeral_step(
    orchestrator: str,
) -> None:
    flags = ARRANGEMENTS["first_two"]
    database = InMemoryArrowDatabase()
    assert _run(_job(database, flags), orchestrator).ok
    CALLS.clear()
    later = _job(database, flags)
    _run(later, orchestrator, load_only=True)
    assert CALLS == {}
    assert later.nodes["double"].as_table().num_rows == 0
    assert later.nodes["total"].as_table().num_rows == 0
