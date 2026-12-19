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
from orcapod.errors import FunctionRestorationWarning, ProvisionalHashWarning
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
    """Count one call of the named function."""
    CALLS[name] = CALLS.get(name, 0) + 1


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    """Double ``x``."""
    _count("double")
    return 2 * x


@function_pod(output_keys="shifted")
def shift(doubled: int, w: int) -> int:
    """Add ``w`` to the doubled value."""
    _count("shift")
    return doubled + w


@function_pod(output_keys="total")
def total(shifted: int) -> int:
    """Add 100 to the shifted value."""
    _count("total")
    return shifted + 100


def _source(source_id: str = "rows") -> DictSource:
    """Two tag columns and two data columns."""
    return DictSource(
        data=[
            {"unit": "u1", "trial": 1, "x": 1, "w": 10},
            {"unit": "u1", "trial": 2, "x": 2, "w": 20},
            {"unit": "u2", "trial": 1, "x": 3, "w": 30},
        ],
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id=source_id,
    )


# The labels of the three steps and which of them are ephemeral; each arrangement
# is recorded in the step order given, so two arrangements record the same graph in
# two orders.
ARRANGEMENTS = {
    "first_two": {"double": True, "shift": True, "total": False},
    "outer_two": {"double": True, "shift": False, "total": True},
    "last_two": {"double": False, "shift": True, "total": True},
}


def _record(
    flags: dict[str, bool], *, reverse_branches: bool = False, source: Any = None
) -> None:
    """Record ``double -> shift -> total`` inside an active job or pipeline.

    ``shift`` reads ``w`` from the source beside ``double``'s output, through a join
    whose arguments are given in either order.
    """
    source = _source() if source is None else source
    doubled = double.pod(source, label="double", ephemeral=flags["double"])
    weights = source.select_data_columns(["w"])
    joined = Join()(weights, doubled) if reverse_branches else Join()(doubled, weights)
    shifted = shift.pod(joined, label="shift", ephemeral=flags["shift"])
    total.pod(shifted, label="total", ephemeral=flags["total"])


def _job(
    database: Any, flags: dict[str, bool], *, reverse_branches: bool = False
) -> PipelineJob:
    """A job over *database* with the three steps recorded with *flags*."""
    job = PipelineJob(name="ephemeral_switch", database=database)
    with job:
        _record(flags, reverse_branches=reverse_branches)
    return job


def _run(job: PipelineJob, orchestrator: str, **kwargs: Any) -> Any:
    """Run *job* on the named orchestrator."""
    if orchestrator == "async":
        return asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(), **kwargs)
        )
    return job.run(orchestrator=SyncPipelineOrchestrator(), **kwargs)


def _rows(job: PipelineJob, label: str) -> list[dict[str, Any]]:
    """A node's rows, sorted by their tags."""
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
    """The pipeline tables a database holds."""
    return {path for path in database.list_table_paths() if path[-1] == "pdb_v3"}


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
        """Each node's hashes, uri and identity path."""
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
    """A job without an ephemeral step makes no ephemeral database."""
    job = _job(
        InMemoryArrowDatabase(), {"double": False, "shift": False, "total": False}
    )
    assert job.ephemeral_database is None
    assert job.run().ok
    assert job.ephemeral_database is None


def test_the_job_makes_one_ephemeral_database_shared_by_its_nodes() -> None:
    """Every function node shares the job's one default."""
    job = _job(InMemoryArrowDatabase(), ARRANGEMENTS["outer_two"])
    default = job.ephemeral_database
    assert isinstance(default, InMemoryArrowDatabase)
    for label in ARRANGEMENTS["outer_two"]:
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is default


@pytest.mark.parametrize("when", ["before_compile", "after_compile"])
def test_set_ephemeral_database_replaces_the_default(tmp_path: Path, when: str) -> None:
    """A database given before or after recording holds the ephemeral results."""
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
    """Every pod form refuses the flag outside a recording job or pipeline."""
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
    """Return ``w``; takes the invocation context."""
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
    """One step cannot be both ephemeral and persistent."""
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
    """An ephemeral job keeps its database; nothing changes on refusal."""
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
    """Without an ephemeral step the database can be detached."""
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
    """Save, full load, read-only load and resave keep every flag."""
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
    """Every loader refuses a function node saved without the flag."""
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
    """A blueprint's flags reach the job made from it."""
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
    """``node.stored_source()`` saves its node's descriptor with the flag; a saved
    descriptor without it is refused when the source config is saved again."""
    from orcapod.pipeline.stored_source import (
        InvalidStoredNodeError,
        stored_node_config_for_resave,
    )

    flags = ARRANGEMENTS["first_two"]
    job = _job(DeltaTableDatabase(tmp_path / "store"), flags)
    assert job.run().ok
    config = job.nodes[label].stored_source().to_config()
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
    """Double ``x``; the function declares its own result database."""
    return 2 * x


@function_pod(output_keys="doubled", pod_cache_database=InMemoryArrowDatabase())
def double_with_pod_cache(x: int) -> int:
    """Double ``x``; the pod declares its own cache database."""
    return 2 * x


OWN_DATABASE_POD_KINDS = ["result_database", "pod_cache_database", "cached_pod"]


def _own_database_pod(kind: str) -> Any:
    """A pod of the named kind that declares its own result database."""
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
        """Record the offending step and expect the refusal."""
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
    """Refused in a blueprint; accepted without the flag."""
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
    """A load-only run in a new session neither computes nor loads ephemeral results."""
    flags = ARRANGEMENTS["first_two"]
    database = InMemoryArrowDatabase()
    assert _run(_job(database, flags), orchestrator).ok
    CALLS.clear()
    later = _job(database, flags)
    _run(later, orchestrator, load_only=True)
    assert CALLS == {}
    assert later.nodes["double"].as_table().num_rows == 0
    assert later.nodes["total"].as_table().num_rows == 0


# ---------------------------------------------------------------------------
# Independent review findings (Codex, PR 745 head 4710977)
# ---------------------------------------------------------------------------


@function_pod(output_keys="tripled")
def triple_w(w: int) -> int:
    """Triple ``w``."""
    _count("triple_w")
    return 3 * w


@function_pod(output_keys="combined")
def combine(doubled: int, tripled: int) -> int:
    """Add the doubled and tripled values."""
    _count("combine")
    return doubled + tripled


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("double_first", [True, False])
@pytest.mark.parametrize("ephemeral_branch", ["double", "triple_w"])
def test_independent_functions_captured_in_either_order(
    orchestrator: str, double_first: bool, ephemeral_branch: str
) -> None:
    """Two independent functions, recorded in both orders, one ephemeral and one
    persistent, then a persistent function over both: the same nodes, identities,
    values and stores whatever the order (Codex finding 6)."""

    def record(job: PipelineJob) -> None:
        """Record both branches in the chosen order, then the step over both."""
        source = _source()
        branches: dict[str, Any] = {}
        order = ["double", "triple_w"] if double_first else ["triple_w", "double"]
        with job:
            for label in order:
                pod = double.pod if label == "double" else triple_w.pod
                branches[label] = pod(
                    source, label=label, ephemeral=label == ephemeral_branch
                )
            combine.pod(
                Join()(branches["double"], branches["triple_w"]), label="combine"
            )

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    record(job)
    reference = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    with reference:
        source = _source()
        d = double.pod(source, label="double")
        t = triple_w.pod(source, label="triple_w")
        combine.pod(Join()(d, t), label="combine")
    for label in ("double", "triple_w", "combine"):
        node, ref = job.nodes[label], reference.nodes[label]
        assert node.node_hash() == ref.node_hash()
        assert node.content_hash() == ref.content_hash()
        assert node.ephemeral is (label == ephemeral_branch)
    assert _run(job, orchestrator).ok
    rows = sorted(
        job.nodes["combine"].as_table().to_pylist(),
        key=lambda row: (row["unit"], row["trial"]),
    )
    assert [row["combined"] for row in rows] == [32, 64, 96]
    assert job.ephemeral_database is not None
    held = {p[0] for p in _result_tables(job.ephemeral_database)}
    stored = {p[0] for p in _result_tables(database)}
    assert held == {ephemeral_branch}
    assert stored == {"double", "triple_w", "combine"} - {ephemeral_branch}


def _csv_source(path: Path) -> Any:
    """Write the three rows to a CSV file and read them as a source."""
    from orcapod.sources import CSVSource

    path.write_text("unit,trial,x,w\nu1,1,1,10\nu1,2,2,20\nu2,1,3,30\n")
    return CSVSource(
        str(path),
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id="rows",
    )


@pytest.mark.parametrize("given", [False, True])
@pytest.mark.parametrize("via", ["file", "repository"])
@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_imported_ephemeral_steps_use_the_destination_ephemeral_database(
    tmp_path: Path, given: bool, via: str, orchestrator: str
) -> None:
    """A template's ephemeral steps take the destination job's ephemeral database:
    the one it was given, or its own default (Codex finding 1)."""
    from orcapod.pipeline import PipelineRepository

    flags = ARRANGEMENTS["first_two"]
    template = PipelineJob(
        name="ephemeral_switch", database=DeltaTableDatabase(tmp_path / "template")
    )
    with template:
        _record(flags, source=_csv_source(tmp_path / "rows.csv"))
    destination = PipelineJob(name="destination", database=InMemoryArrowDatabase())
    chosen = InMemoryArrowDatabase()
    if given:
        destination.set_ephemeral_database(chosen)
    if via == "file":
        path = tmp_path / "template.json"
        template.save(path)
        destination.add_from_template(path)
    else:
        repository = PipelineRepository(InMemoryArrowDatabase())
        repository.publish(template)
        destination.add_from_template(repository, "ephemeral_switch")

    ephemeral = destination.ephemeral_database
    assert ephemeral is not None
    if given:
        assert ephemeral is chosen
    for label, is_ephemeral in flags.items():
        node = destination.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral is is_ephemeral
        assert node.ephemeral_result_database is ephemeral
    assert _run(destination, orchestrator).ok
    assert {p[0] for p in _result_tables(ephemeral)} == {
        destination.nodes[label].node_uri[0] for label, e in flags.items() if e
    }


class _RefusingDatabase(InMemoryArrowDatabase):
    """An ephemeral database that cannot store a result table with ``refused``."""

    def __init__(self, refused: str) -> None:
        """Create the test double."""
        super().__init__()
        self._refused = refused

    def require_storable(self, schema: Any) -> None:
        """Refuse a schema that holds the refused column."""
        from orcapod.errors import UnstorableColumnError

        if self._refused in schema.names:
            raise UnstorableColumnError(
                database_kind="Refusing",
                column=self._refused,
                arrow_type=schema.field(self._refused).type,
                reason="refused by the test",
            )


@pytest.mark.parametrize("refused", ["doubled", "total"])
def test_a_compile_refused_by_the_ephemeral_database_leaves_the_job_unchanged(
    refused: str,
) -> None:
    """Every new node is checked before the graph is published or any node is
    attached; a refusal leaves the job as it was (Codex finding 2)."""
    from orcapod.errors import UnstorableColumnError

    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    refusing = _RefusingDatabase(refused)
    job.set_ephemeral_database(refusing)
    with pytest.raises(UnstorableColumnError):
        with job:
            _record({"double": True, "shift": False, "total": True})
    # No graph was published and nothing is runnable: the run refuses, nothing is
    # computed with a node-local default.
    assert job.nodes == {}
    assert job.ephemeral_database is refusing
    CALLS.clear()
    with pytest.raises((UnstorableColumnError, RuntimeError)):
        job.run()
    assert CALLS == {}
    assert job.nodes == {}


def test_a_refused_new_step_leaves_the_compiled_steps_as_they_were() -> None:
    """A refused recompile keeps every node the job held."""
    from orcapod.errors import UnstorableColumnError

    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    job.set_ephemeral_database(_RefusingDatabase("total"))
    source = _source()
    with job:
        doubled = double.pod(source, label="double", ephemeral=True)
    before = dict(job.nodes)
    with pytest.raises(UnstorableColumnError):
        with job:
            joined = Join()(doubled, source.select_data_columns(["w"]))
            total.pod(shift.pod(joined, label="shift"), label="total", ephemeral=True)
    assert dict(job.nodes) == before
    assert all(job.nodes[label] is node for label, node in before.items())


@pytest.mark.parametrize("loader", ["job", "pipeline"])
def test_a_saved_context_taking_node_marked_ephemeral_is_refused_on_load(
    tmp_path: Path, loader: str
) -> None:
    """Refused with the node's name, never degraded to a read-only node (Codex
    finding 3)."""
    job = PipelineJob(
        name="ephemeral_switch", database=DeltaTableDatabase(tmp_path / "s")
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with job:
            notify.pod(_source(), label="notify")
    path = tmp_path / "saved.json"
    if loader == "pipeline":
        job.pipeline.save(path)
    else:
        job.save(path)
    document = json.loads(path.read_text())
    nodes = (document if loader == "pipeline" else document["pipeline"])["nodes"]
    for node in nodes.values():
        if node["label"] == "notify":
            node["ephemeral"] = True
    path.write_text(json.dumps(document))
    with warnings.catch_warnings():
        warnings.simplefilter("error", FunctionRestorationWarning)
        warnings.filterwarnings("ignore", category=ProvisionalHashWarning)
        with pytest.raises(ValueError, match="'notify'.*invocation context"):
            if loader == "pipeline":
                Pipeline.load(path)
            else:
                PipelineJob.load(path)


def test_a_saved_node_whose_pod_has_its_own_database_marked_ephemeral_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A saved function config does not keep the pod's own database, so the restored
    pod is replaced here by one that has it: the loader refuses it rather than
    degrading the node to a read-only one."""
    import orcapod.pipeline.serialization as serialization

    monkeypatch.setattr(
        serialization,
        "resolve_saved_function_pod",
        lambda descriptor: double_with_result_database.pod,
    )
    job = PipelineJob(
        name="ephemeral_switch", database=DeltaTableDatabase(tmp_path / "s")
    )
    with job:
        double_with_result_database.pod(_source(), label="owned")
    path = tmp_path / "saved.json"
    job.save(path)
    document = json.loads(path.read_text())
    for node in document["pipeline"]["nodes"].values():
        if node["label"] == "owned":
            node["ephemeral"] = True
    path.write_text(json.dumps(document))
    with warnings.catch_warnings():
        warnings.simplefilter("error", FunctionRestorationWarning)
        with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL) as raised:
            PipelineJob.load(path)
    assert "Loading function node 'owned'" in "\n".join(raised.value.__notes__)


def test_a_missing_flag_is_refused_without_a_restoration_warning(
    tmp_path: Path,
) -> None:
    """A missing flag is refused before any read-only fallback warns."""
    job = _job(DeltaTableDatabase(tmp_path / "s"), ARRANGEMENTS["first_two"])
    path = tmp_path / "saved.json"
    job.save(path)
    document = json.loads(path.read_text())
    for node in document["pipeline"]["nodes"].values():
        node.pop("ephemeral", None)
    path.write_text(json.dumps(document))
    with warnings.catch_warnings():
        warnings.simplefilter("error", FunctionRestorationWarning)
        with pytest.raises(ValueError, match="missing the required 'ephemeral'"):
            PipelineJob.load(path)


class _WatchingTracker:
    """A tracker that sees invocations but records no pipeline steps."""

    def __init__(self) -> None:
        """Create the test double."""
        self.active = True

    def set_active(self, active: bool = True) -> None:
        """Set whether the tracker is active."""
        self.active = active

    def is_active(self) -> bool:
        """Whether the tracker is active."""
        return self.active

    def records_pipeline_steps(self) -> bool:
        """This tracker records no pipeline steps."""
        return False

    def record_operator_pod_invocation(self, *args: Any, **kwargs: Any) -> None:
        """Ignore the invocation."""
        pass

    def record_function_pod_invocation(self, *args: Any, **kwargs: Any) -> None:
        """Ignore the invocation."""
        pass

    def record_side_effect_pod_invocation(self, *args: Any, **kwargs: Any) -> None:
        """Ignore the invocation."""
        pass


def test_a_tracker_that_records_no_pipeline_steps_does_not_count() -> None:
    """ephemeral=True with only such a tracker active is refused (Codex finding 4)."""
    from orcapod.core.tracker import DEFAULT_TRACKER_MANAGER

    tracker = _WatchingTracker()
    DEFAULT_TRACKER_MANAGER.register_tracker(tracker)  # pyright: ignore[reportArgumentType]
    try:
        assert DEFAULT_TRACKER_MANAGER.get_active_trackers()
        with pytest.raises(ValueError, match="recorded in a job or pipeline"):
            double.pod(_source(), ephemeral=True)
        # With a job recording beside it, the flag is accepted.
        job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
        with job:
            double.pod(_source(), label="double", ephemeral=True)
        assert job.nodes["double"].ephemeral is True
    finally:
        DEFAULT_TRACKER_MANAGER.deregister_tracker(tracker)  # pyright: ignore[reportArgumentType]


def test_a_publication_with_only_the_flag_changed_is_a_new_version() -> None:
    """The flag is in the saved document, so a publication that changes only the
    flag is a new version with the same job hash (ITL-2168; Codex finding 5)."""
    from orcapod.pipeline import PipelineRepository

    repository = PipelineRepository(InMemoryArrowDatabase())
    plain = repository.publish(
        _job(InMemoryArrowDatabase(), {"double": False, "shift": False, "total": False})
    )
    ephemeral = repository.publish(
        _job(InMemoryArrowDatabase(), ARRANGEMENTS["first_two"])
    )
    assert ephemeral.job_hash == plain.job_hash
    assert (plain.version, ephemeral.version) == (1, 2)
    assert (
        repository.publish(_job(InMemoryArrowDatabase(), ARRANGEMENTS["first_two"]))
        == ephemeral
    )


# ---------------------------------------------------------------------------
# CodeRabbit findings (PR 745 head 1ece3b9)
# ---------------------------------------------------------------------------


def _doubling(x: int) -> int:
    """Double ``x``: the body of the proxy-bound function below."""
    return 2 * x


@pytest.mark.parametrize("form", ["call", "process"])
def test_a_proxy_bound_to_a_function_with_its_own_database_cannot_be_ephemeral(
    form: str,
) -> None:
    """A proxy that binds a cached data function writes to that function's own
    database, as the cached function itself would, so it is refused alike."""
    from orcapod.core.data_function import CachedDataFunction, PythonDataFunction
    from orcapod.core.data_function_proxy import DataFunctionProxy

    function = PythonDataFunction(_doubling, output_keys="doubled", version="v1.0")
    proxy = DataFunctionProxy(
        config=function.to_config(),
        content_hash_str=function.content_hash().to_string(),
        pipeline_hash_str=function.pipeline_hash().to_string(),
    )
    cached = CachedDataFunction(
        function,  # pyright: ignore[reportArgumentType]  # PythonDataFunction is not yet typed as matching DataFunctionProtocol; it works at runtime
        result_database=InMemoryArrowDatabase(),
    )
    proxy.bind(cached)
    pod = FunctionPod(
        proxy  # pyright: ignore[reportArgumentType]  # DataFunctionProxy is not yet typed as matching DataFunctionProtocol; it works at runtime
    )
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    with job:
        source = _source()
        with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL):
            if form == "call":
                pod(source, label="proxied", ephemeral=True)
            else:
                pod.process(
                    source.select_data_columns(["x"]), label="proxied", ephemeral=True
                )
        pod(source, label="proxied")
    assert job.nodes["proxied"].ephemeral is False


def test_an_import_keeps_the_ephemeral_database_attached_to_a_retained_node(
    tmp_path: Path,
) -> None:
    """The first ephemeral step a job imports makes the job's default; a node the
    job already holds keeps a database attached to it directly, so the results it
    holds stay readable through it."""
    job = PipelineJob(name="destination", database=InMemoryArrowDatabase())
    with job:
        double.pod(
            DictSource(
                data=[{"unit": "u9", "trial": 1, "x": 9}],
                tag_columns=["unit", "trial"],
                tag_only_columns=True,
                source_id="destination_rows",
            ),
            label="double",
        )
    retained = job.nodes["double"]
    assert isinstance(retained, FunctionJobNode)
    scratch = InMemoryArrowDatabase()
    retained.set_ephemeral_database(scratch)
    assert job.ephemeral_database is None

    template = PipelineJob(
        name="ephemeral_switch", database=DeltaTableDatabase(tmp_path / "t")
    )
    with template:
        _record(ARRANGEMENTS["first_two"], source=_csv_source(tmp_path / "r.csv"))
    path = tmp_path / "template.json"
    template.save(path)
    labels = job.add_from_template(path)

    default = job.ephemeral_database
    assert isinstance(default, InMemoryArrowDatabase)
    assert default is not scratch
    assert job.nodes["double"] is retained
    assert retained.ephemeral_result_database is scratch
    for label in ("shift", "total", labels["double"]):
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is default


# ---------------------------------------------------------------------------
# CodeRabbit findings (PR 745 heads 171e2c6 and da014fe)
# ---------------------------------------------------------------------------


def _unbound_proxy() -> Any:
    """An unbound proxy of ``_doubling`` and the function it stands for."""
    from orcapod.core.data_function import PythonDataFunction
    from orcapod.core.data_function_proxy import DataFunctionProxy

    function = PythonDataFunction(_doubling, output_keys="doubled", version="v1.0")
    proxy = DataFunctionProxy(
        config=function.to_config(),
        content_hash_str=function.content_hash().to_string(),
        pipeline_hash_str=function.pipeline_hash().to_string(),
    )
    return proxy, function


def _proxy_pod(proxy: Any) -> FunctionPod:
    """A function pod over *proxy*."""
    return FunctionPod(
        proxy  # pyright: ignore[reportArgumentType]  # DataFunctionProxy is not yet typed as matching DataFunctionProtocol; it works at runtime
    )


def _cached(function: Any, database: Any) -> Any:
    """*function* with its own result database."""
    from orcapod.core.data_function import CachedDataFunction

    return CachedDataFunction(function, result_database=database)


RUN_KINDS = ["sync", "async", "node", "downstream_node", "load_only"]


def _run_kind(job: PipelineJob, kind: str, label: str) -> Any:
    """Run *job*, its node *label*, or the operator node after it, the named way."""
    if kind == "node":
        return job.nodes[label].run()
    if kind == "downstream_node":
        return job.nodes["selected"].run()
    if kind == "load_only":
        return job.run(load_only=True)
    return _run(job, kind)


@pytest.mark.parametrize("kind", RUN_KINDS)
def test_a_binding_chain_to_a_function_with_its_own_database_is_refused_before_a_run(
    kind: str,
) -> None:
    """Binding stays free, but an ephemeral step whose proxy leads, through any
    chain of proxies, to a function with its own result database is refused before
    the run reads or stores anything; a plain binding then runs."""
    first, function = _unbound_proxy()
    second, _ = _unbound_proxy()
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    with job:
        proxied = _proxy_pod(first)(_source(), label="proxied", ephemeral=True)
        proxied.select_data_columns(["doubled"], label="selected")

    owned = InMemoryArrowDatabase()
    first.bind(second)
    second.bind(_cached(function, owned))  # binding itself is not restricted
    with pytest.raises(ValueError, match=f"'proxied'.*{OWN_DATABASE_REFUSAL}"):
        _run_kind(job, kind, "proxied")
    assert owned.list_table_paths() == []
    assert database.list_table_paths() == []

    second.bind(function)
    if kind != "load_only":
        _run_kind(job, kind, "proxied")
        assert owned.list_table_paths() == []
        assert _result_tables(database) == set()
        assert job.ephemeral_database is not None
        assert len(_result_tables(job.ephemeral_database)) == 1


def test_a_binding_chain_to_a_function_with_its_own_database_is_refused_at_compile() -> (
    None
):
    """A compile builds the step's node, which checks the chain as bound."""
    first, function = _unbound_proxy()
    second, _ = _unbound_proxy()
    job = PipelineJob(
        name="ephemeral_switch", database=InMemoryArrowDatabase(), auto_compile=False
    )
    with job:
        _proxy_pod(first)(_source(), label="proxied", ephemeral=True)
    first.bind(second)
    second.bind(_cached(function, InMemoryArrowDatabase()))
    with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL):
        job.compile()


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_refused_ephemeral_recording_leaves_the_proxy_free(orchestrator: str) -> None:
    """A refused ephemeral recording leaves nothing behind: the proxy is then bound
    to a function with its own result database for the persistent step, which
    stores there."""
    proxy, function = _unbound_proxy()
    pod = _proxy_pod(proxy)
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    with job:
        source = _source()
        pod(source, label="proxied")
        with pytest.raises(ValueError, match="already recorded with ephemeral=False"):
            pod(source, label="proxied", ephemeral=True)

    owned = InMemoryArrowDatabase()
    proxy.bind(_cached(function, owned))
    assert _run(job, orchestrator).ok
    assert owned.list_table_paths() != []


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("order", ["plain_first", "chained_first"])
def test_two_ephemeral_proxy_steps_in_either_order(
    orchestrator: str, order: str
) -> None:
    """With two ephemeral steps (two nodes, over two sources), only the one whose
    chain owns a database is named, whichever is recorded first; nothing is
    written."""
    plain, plain_function = _unbound_proxy()
    chained, chained_function = _unbound_proxy()
    plain.bind(plain_function)
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    steps = [("plain", plain, "rows"), ("chained", chained, "other_rows")]
    with job:
        for label, proxy, source_id in steps if order == "plain_first" else steps[::-1]:
            _proxy_pod(proxy)(_source(source_id), label=label, ephemeral=True)
    plain_node, chained_node = job.nodes["plain"], job.nodes["chained"]
    assert isinstance(plain_node, FunctionJobNode)
    assert isinstance(chained_node, FunctionJobNode)
    assert plain_node is not chained_node
    owned = InMemoryArrowDatabase()
    chained.bind(_cached(chained_function, owned))
    with pytest.raises(ValueError, match=OWN_DATABASE_REFUSAL) as refused:
        _run(job, orchestrator)
    assert "'chained'" in str(refused.value)
    assert "'plain'" not in str(refused.value)
    assert owned.list_table_paths() == []
    assert database.list_table_paths() == []


# ---------------------------------------------------------------------------
# After #742 (ITL-2122): a compile keeps the job's nodes and what is attached
# ---------------------------------------------------------------------------


def _doubled(x: int) -> int:
    """Double ``x``: a function wrapped in two pod objects below."""
    return 2 * x


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_an_ephemeral_step_recorded_again_with_another_pod_object_compiles(
    orchestrator: str,
) -> None:
    """A step recorded again with another pod object rebuilds its node. The node
    holds the job's ephemeral database, which the rebuilt node is given again, so
    the compile goes through and the results stay in that database only."""
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="ephemeral_switch", database=database)
    source = _source()
    with job:
        function_pod(output_keys="doubled")(_doubled).pod(
            source.select_data_columns(["x"]), label="doubled", ephemeral=True
        )
    default = job.ephemeral_database
    assert default is not None

    again = function_pod(output_keys="doubled")(_doubled)
    with job:
        again.pod(source.select_data_columns(["x"]), label="doubled", ephemeral=True)
    rebuilt = job.nodes["doubled"]
    assert isinstance(rebuilt, FunctionJobNode)
    assert rebuilt.producer is again.pod
    assert rebuilt.ephemeral_result_database is default
    assert _run(job, orchestrator).ok
    assert _result_tables(database) == set()
    assert len(_result_tables(default)) == 1


def test_a_recompile_keeps_the_ephemeral_database_attached_to_a_kept_node() -> None:
    """New nodes take the job's ephemeral database; a kept node keeps one attached
    to it directly, so the results it holds stay readable (as on an import)."""
    job = PipelineJob(name="ephemeral_switch", database=InMemoryArrowDatabase())
    source = _source()
    with job:
        doubled = double.pod(source, label="double")
    kept = job.nodes["double"]
    assert isinstance(kept, FunctionJobNode)
    scratch = InMemoryArrowDatabase()
    kept.set_ephemeral_database(scratch)

    with job:
        joined = Join()(doubled, source.select_data_columns(["w"]))
        shift.pod(joined, label="shift", ephemeral=True)

    default = job.ephemeral_database
    assert isinstance(default, InMemoryArrowDatabase)
    assert default is not scratch
    assert job.nodes["double"] is kept
    assert kept.ephemeral_result_database is scratch
    added = job.nodes["shift"]
    assert isinstance(added, FunctionJobNode)
    assert added.ephemeral_result_database is default
