"""Public read-only accessors of sources, nodes, jobs and repositories (ITL-2267).

Each accessor replaces a private attribute a downstream caller read: where a cache,
node or repository keeps its data, what a wrapper wraps, the saved document of a
job, and a check of the exact document a repository stores or loads. Everything is
exercised through the public interface.
"""

from __future__ import annotations

import json
from pathlib import Path
from collections.abc import Iterator
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.databases import (
    ConnectorArrowDatabase,
    InMemoryArrowDatabase,
    SQLiteConnector,
)
from orcapod.operators import SelectDataColumns
from orcapod.pipeline import serialization
from orcapod.side_effects import SideEffectJobNode, SideEffectPod, tap_pod
from orcapod.sources import CSVSource, DerivedSource, DictSource, SpiralDBTableSource
from orcapod.types import CacheMode, Condition
from tests.test_databases import fake_spiral_sdk

NAME = ("reports", "daily")


@function_pod(output_keys="total")
def add_pair(x: int, y: int) -> int:
    """Add the two input columns."""
    return x + y


def _source(value: int, source_id: str | None = None) -> DictSource:
    """A two-tag, two-data input."""
    return DictSource(
        data=[
            {"group": "a", "trial": 1, "x": value, "y": 1},
            {"group": "b", "trial": 2, "x": value, "y": 2},
        ],
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=source_id or f"measurements_{value}",
    )


def _job(
    database: InMemoryArrowDatabase | None,
    value: int = 1,
    *,
    name: str | tuple[str, ...] = "daily",
    result_database: InMemoryArrowDatabase | None = None,
) -> PipelineJob:
    """A job with a function node ``total`` and an operator node ``picked``."""
    job = PipelineJob(name=name, database=database, result_database=result_database)
    with job:
        total = add_pair.pod(_source(value), label="total")
        _ = SelectDataColumns(["total"])(total, label="picked")
    return job


# ------------------------------------------------------------------ CachedSource


def test_a_cache_gives_its_database_and_its_source() -> None:
    """A cache gives its database and the source it wraps; a source still has no upstream."""
    first, second = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    source_a, source_b = _source(1), _source(2)
    cache_a = source_a.cached(cache_database=first)
    cache_b = source_b.cached(cache_database=second, cache_path_prefix=("p", "q"))
    assert cache_a.cache_database is first
    assert cache_b.cache_database is second
    assert cache_a.cached_source is source_a
    assert cache_b.cached_source is source_b
    # Pipeline-graph inputs are unchanged: a source has none.
    assert cache_a.upstreams == () and cache_a.producer is None
    with pytest.raises(AttributeError):
        cache_a.cache_database = second  # pyright: ignore[reportAttributeAccessIssue]


def test_a_cache_database_is_unchanged_by_a_read() -> None:
    """Reading a cache leaves its ``cache_database`` the object given."""
    database = InMemoryArrowDatabase()
    cache = _source(1).cached(cache_database=database)
    _ = cache.as_table()
    assert cache.cache_database is database


# ------------------------------------------------------------------ DerivedSource


def test_a_derived_source_gives_the_node_it_reads() -> None:
    """``node.as_source()`` gives a source whose ``origin`` is that node, function or operator."""
    job = _job(InMemoryArrowDatabase())
    _ = job.run()
    total, picked = job.nodes["total"], job.nodes["picked"]
    assert isinstance(total, FunctionJobNode)
    assert isinstance(picked, OperatorJobNode)
    assert total.as_source().origin is total
    assert picked.as_source().origin is picked


def test_a_derived_source_over_a_source_gives_that_source() -> None:
    """A ``tags_as_data`` derivation's ``origin`` is the root source it was given."""
    root = _source(1)
    derived = DerivedSource(
        root, source_id="copied", tags_as_data={"group": "group_copy", "trial": "t"}
    )
    assert derived.origin is root
    assert derived.stored_result_origin is None
    with pytest.raises(AttributeError):
        derived.origin = root  # pyright: ignore[reportAttributeAccessIssue]


def test_after_a_load_the_origin_is_the_reopened_node(tmp_path: Path) -> None:
    """After a load, a job-node origin is the node reopened from storage, not the writer's."""
    database = InMemoryArrowDatabase()
    job = _job(database)
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=database)
    reopened = loaded.nodes["total"]
    origin = reopened.as_source().origin
    assert origin is reopened
    assert origin is not job.nodes["total"]


# ------------------------------------------------------------------ job nodes


def test_nodes_report_no_database_before_one_is_attached() -> None:
    """Every node database accessor is ``None`` before databases are attached."""
    job = _job(None)
    total, picked = job.nodes["total"], job.nodes["picked"]
    assert isinstance(total, FunctionJobNode)
    assert isinstance(picked, OperatorJobNode)
    assert total.pipeline_database is None
    assert total.result_database is None
    assert total.ephemeral_result_database is None
    assert picked.cache_database is None


@pytest.mark.parametrize("name", ["daily", ("reports", "daily")])
def test_nodes_report_the_jobs_views(name: str | tuple[str, ...]) -> None:
    """In a job, a node's databases are the job's views under the job's name."""
    database = InMemoryArrowDatabase()
    job = _job(database, name=name)
    total, picked = job.nodes["total"], job.nodes["picked"]
    assert isinstance(total, FunctionJobNode)
    assert isinstance(picked, OperatorJobNode)
    scope = (name,) if isinstance(name, str) else name
    pipeline_database = total.pipeline_database
    result_database = total.result_database
    cache_database = picked.cache_database
    assert pipeline_database is not None and result_database is not None
    assert cache_database is not None
    assert pipeline_database.base_path == scope
    # By default the results are kept beside the pipeline records, under ``_result``.
    assert result_database.base_path == (*scope, "_result")
    assert cache_database.base_path == scope
    assert picked.cache_mode is CacheMode.OFF


def test_a_separate_result_database_is_the_nodes() -> None:
    """A job's separate result database is the function node's ``result_database`` itself."""
    database, results = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    job = _job(database, result_database=results)
    total = job.nodes["total"]
    assert isinstance(total, FunctionJobNode)
    assert total.result_database is results
    pipeline_database = total.pipeline_database
    assert pipeline_database is not None and pipeline_database is not results


def test_attach_databases_sets_what_the_accessors_report() -> None:
    """``attach_databases`` sets what the pipeline, result and cache accessors report."""
    job = _job(None)
    total, picked = job.nodes["total"], job.nodes["picked"]
    assert isinstance(total, FunctionJobNode)
    assert isinstance(picked, OperatorJobNode)
    pipeline, results = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    total.attach_databases(pipeline_database=pipeline, result_database=results)
    picked.attach_databases(pipeline, cache_mode=CacheMode.LOG)
    assert total.pipeline_database is pipeline
    assert total.result_database is results
    assert picked.cache_database is pipeline
    assert picked.cache_mode is CacheMode.LOG


def test_the_ephemeral_database_is_set_only_through_its_setter() -> None:
    """``ephemeral_result_database`` is read-only; ``set_ephemeral_database`` sets it."""
    job = _job(InMemoryArrowDatabase())
    total = job.nodes["total"]
    assert isinstance(total, FunctionJobNode)
    scratch = InMemoryArrowDatabase()
    with pytest.raises(AttributeError):
        total.ephemeral_result_database = scratch  # pyright: ignore[reportAttributeAccessIssue]
    assert total.ephemeral_result_database is None
    total.set_ephemeral_database(scratch)
    assert total.ephemeral_result_database is scratch
    # The ephemeral database is not the result database.
    assert total.result_database is not scratch
    total.set_ephemeral_database(None)
    assert total.ephemeral_result_database is None


def test_the_node_accessors_are_read_only() -> None:
    """The node database accessors cannot be assigned."""
    job = _job(InMemoryArrowDatabase())
    total, picked = job.nodes["total"], job.nodes["picked"]
    other = InMemoryArrowDatabase()
    with pytest.raises(AttributeError):
        total.pipeline_database = other
    with pytest.raises(AttributeError):
        total.result_database = other
    with pytest.raises(AttributeError):
        picked.cache_database = other


# ------------------------------------------------------------------ ConnectorArrowDatabase


def test_a_connector_database_gives_its_connector(tmp_path: Path) -> None:
    """A connector database and its views give the same connector."""
    connector = SQLiteConnector(str(tmp_path / "db.sqlite"))
    try:
        database = ConnectorArrowDatabase(connector)
        assert database.connector is connector
        assert database.at("a").connector is connector
        assert database.at("a", "b").at("c").connector is connector
        with pytest.raises(AttributeError):
            database.connector = connector  # pyright: ignore[reportAttributeAccessIssue]
    finally:
        connector.close()


# ------------------------------------------------------------------ PipelineJob.to_json


def test_to_json_is_what_save_writes(tmp_path: Path) -> None:
    """``to_json()`` is byte for byte what ``save`` writes, before and after a run."""
    job = _job(InMemoryArrowDatabase())
    before = job.to_json()
    _ = job.run()
    after = job.to_json()
    path = tmp_path / "job.json"
    job.save(path)
    assert path.read_text(encoding="utf-8") == after
    assert json.loads(before)["run"]["status"] != json.loads(after)["run"]["status"]


def test_to_json_is_covered_by_the_marked_job_refusal() -> None:
    """``to_json`` is a guarded public method, not an inspection one.

    The enumeration in ``test_marked_job_refuses_every_member`` calls it on a marked
    job.
    """
    from orcapod.pipeline.job import PIPELINE_JOB_INSPECTION

    assert "to_json" not in PIPELINE_JOB_INSPECTION


# ------------------------------------------------------------------ PipelineRepository


def test_a_repository_gives_its_database() -> None:
    """A repository gives the database it was built over, read-only."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    assert repository.database is database
    with pytest.raises(AttributeError):
        repository.database = database  # pyright: ignore[reportAttributeAccessIssue]


def test_the_validator_sees_exactly_what_is_stored_and_loaded() -> None:
    """Publish and both load modes give the validator the same stored document."""
    database = InMemoryArrowDatabase()
    job = _job(database)
    _ = job.run()
    repository = PipelineRepository(InMemoryArrowDatabase())
    published: list[str] = []
    publication = repository.publish(job, NAME, validator=published.append)
    assert len(published) == 1
    loaded_documents: list[str] = []
    full = repository.load(NAME, database=database, validator=loaded_documents.append)
    view = repository.load(
        NAME, read_only=True, database=database, validator=loaded_documents.append
    )
    assert loaded_documents == [published[0], published[0]]
    assert full.publication == publication
    assert view.publication == publication


def test_a_rebind_in_the_validator_changes_nothing_stored() -> None:
    """Validation and storage are one step: the document checked is the one stored."""
    database = InMemoryArrowDatabase()
    job = _job(database, 1)
    repository = PipelineRepository(InMemoryArrowDatabase())
    validated: list[str] = []

    def rebind_after_checking(document: str) -> None:
        """Record the document, then rebind the job's slot."""
        validated.append(document)
        job.bind(sources={"measurements_1": _source(7, "other_measurements")})

    _ = repository.publish(job, NAME, validator=rebind_after_checking)
    stored: list[str] = []
    _ = repository.load(NAME, database=database, validator=stored.append)
    assert stored == validated
    # The job did change, after the document was built.
    assert job.to_json() != validated[0]


def test_a_validator_that_raises_publishes_nothing() -> None:
    """A raising validator stores no version; its exception propagates unchanged."""
    job = _job(InMemoryArrowDatabase())
    repository = PipelineRepository(InMemoryArrowDatabase())
    refusal = ValueError("not reviewed")

    def refuse(document: str) -> None:
        """Refuse every document."""
        raise refusal

    with pytest.raises(ValueError) as caught:
        _ = repository.publish(job, NAME, validator=refuse)
    assert caught.value is refusal
    assert repository.list_versions(NAME) == []
    assert job.publication is None


def test_a_validator_runs_on_a_republish_of_the_same_document() -> None:
    """A republish that stores nothing still runs the validator, and a raise refuses it."""
    job = _job(InMemoryArrowDatabase())
    repository = PipelineRepository(InMemoryArrowDatabase())
    first = repository.publish(job, NAME)
    seen: list[str] = []
    again = repository.publish(job, NAME, validator=seen.append)
    assert again == first
    assert len(seen) == 1
    with pytest.raises(LookupError):
        _ = repository.publish(job, NAME, validator=_raise_lookup)
    assert [p.version for p in repository.list_versions(NAME)] == [1]


def _raise_lookup(document: str) -> None:
    """A validator that refuses every document with ``LookupError``."""
    raise LookupError(document[:0])


def test_a_validator_return_value_is_ignored() -> None:
    """A validator returning a false value does not refuse."""
    job = _job(InMemoryArrowDatabase())
    repository = PipelineRepository(InMemoryArrowDatabase())
    publication = repository.publish(job, NAME, validator=lambda _: False)
    assert publication.version == 1
    loaded = repository.load(NAME, validator=lambda _: False)
    assert loaded.publication == publication


def _record_rebuilds(monkeypatch: pytest.MonkeyPatch, calls: list[str]) -> None:
    """Record every call of a saved-job rebuilder (a source, database, pod, ...).

    ``PipelineJob.load`` imports them from ``orcapod.pipeline.serialization`` when
    it runs, so patching the module records each one it calls.
    """
    for name in dir(serialization):
        if not name.startswith("resolve_"):
            continue
        original = getattr(serialization, name)

        def recorded(
            *args: object,
            _original: Any = original,
            _name: str = name,
            **kwargs: object,
        ) -> object:
            """Record the rebuilder's name, then call it."""
            calls.append(_name)
            return _original(*args, **kwargs)

        monkeypatch.setattr(serialization, name, recorded)


@pytest.mark.parametrize("read_only", [False, True])
def test_a_load_validator_runs_before_any_source_is_rebuilt(
    tmp_path: Path, read_only: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The validator is called before any rebuilder; a refusal calls none.

    Both load modes are checked with every rebuilder instrumented. A full load
    that passes its check rebuilds the source afterwards (the control); a read-only
    load opens sources only when a view reads them, so for it the refusal must
    also leave every rebuilder uncalled.
    """
    csv = tmp_path / "rows.csv"
    _ = csv.write_text("group,trial,x,y\na,1,1,1\nb,2,1,2\n", encoding="utf-8")
    source = CSVSource(str(csv), tag_columns=["group", "trial"], tag_only_columns=True)
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="daily", database=database)
    with job:
        _ = add_pair.pod(source, label="total")
    repository = PipelineRepository(InMemoryArrowDatabase())
    _ = repository.publish(job, NAME)
    calls: list[str] = []
    _record_rebuilds(monkeypatch, calls)

    def accept(document: str) -> None:
        """Record that the validator ran, and accept."""
        calls.append("validator")

    _ = repository.load(NAME, read_only=read_only, database=database, validator=accept)
    assert calls[0] == "validator"
    if not read_only:
        assert "resolve_source_from_config" in calls[1:]

    calls.clear()
    refusal = RuntimeError("refused before rebuilding")

    def refuse(document: str) -> None:
        """Record that the validator ran, then refuse."""
        calls.append("validator")
        raise refusal

    with pytest.raises(RuntimeError) as caught:
        _ = repository.load(
            NAME, read_only=read_only, database=database, validator=refuse
        )
    assert caught.value is refusal
    assert calls == ["validator"]


def _restricted_spiral_job(tmp_path: Path) -> Iterator[PipelineJob]:
    """A job over a SpiralDB table (fake SDK) restricted by ``where(unit="u1")``."""
    keys = [
        pa.field("unit", pa.large_string(), False),
        pa.field("t", pa.int64(), False),
    ]
    schema = pa.schema([*keys, pa.field("x", pa.int64(), False)])
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject("p1").create_table(
            "d1.units", key_schema=keys
        )
        table.write(
            pa.Table.from_pydict(
                {"unit": ["u0", "u1", "u1"], "t": [0, 1, 2], "x": [1, 2, 3]},
                schema=schema,
            )
        )
        table.record(schema)
        source = SpiralDBTableSource(
            "p1", "units", dataset="d1", tag_only_columns=True
        ).where(unit="u1")
        job = PipelineJob(name="daily", database=InMemoryArrowDatabase())
        with job:
            _ = double.pod(source, label="doubled")
        yield job


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    """Double the input column."""
    return 2 * x


def _saved_where(document: str) -> dict[str, object]:
    """The ``where`` mapping the one saved source of ``document`` records."""
    sources = cast(
        "dict[str, dict[str, object]]", json.loads(document)["bindings"]["sources"]
    )
    (config,) = sources.values()
    return cast("dict[str, object]", config["where"])


def test_both_validators_take_the_restriction_policy_into_account(
    tmp_path: Path,
) -> None:
    """The validator sees the stored document, restriction stripped or kept.

    Over a source restricted by ``where``, the document checked on publish and the
    one checked on load both omit the restriction by default, and both keep it with
    ``keep_restrictions=True``.
    """
    for job in _restricted_spiral_job(tmp_path):
        assert _saved_where(job.to_json()) != {}
        repository = PipelineRepository(InMemoryArrowDatabase())
        for keep in (False, True):
            seen: list[str] = []
            stored: list[str] = []
            publication = repository.publish(
                job, (*NAME, str(keep)), keep_restrictions=keep, validator=seen.append
            )
            _ = repository.load(
                publication.name, read_only=True, validator=stored.append
            )
            assert stored == seen
            if keep:
                assert Condition.from_config(_saved_where(seen[0])) == Condition.of(
                    unit="u1"
                )
            else:
                assert _saved_where(seen[0]) == {}


# ------------------------------------------------- an equivalent publication returned


def _ran(job: PipelineJob) -> PipelineJob:
    """``job`` after a run: its saved run metadata differs, its comparison does not."""
    _ = job.run()
    return job


def test_an_equivalent_existing_publication_is_validated_as_stored() -> None:
    """An existing equivalent publication's own stored document is validated too.

    Publications are compared without run metadata, so ``publish`` can return one
    that stores another document than the candidate.
    """
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _job(database)
    first = repository.publish(job, NAME)
    stored: list[str] = []
    _ = repository.load(NAME, database=database, validator=stored.append)
    _ = _ran(job)
    candidate = job.to_json()
    assert candidate != stored[0]

    seen: list[str] = []
    again = repository.publish(job, NAME, validator=seen.append)
    assert again == first
    assert seen == [candidate, stored[0]]

    def refuse_the_unrun(document: str) -> None:
        """Refuse a document whose run status is not the candidate's."""
        if (
            json.loads(document)["run"]["status"]
            != json.loads(candidate)["run"]["status"]
        ):
            raise ValueError("the stored publication was not run")

    with pytest.raises(ValueError, match="was not run"):
        _ = repository.publish(job, NAME, validator=refuse_the_unrun)
    assert [p.version for p in repository.list_versions(NAME)] == [1]


def test_a_publisher_that_wins_the_version_has_its_document_validated() -> None:
    """A publisher that wins the version has its stored document validated.

    Another publisher stores an equivalent document at the chosen version between the
    check of the candidate and its write; the winner's document is validated before
    its publication is returned.
    """
    database = InMemoryArrowDatabase()
    store = InMemoryArrowDatabase()
    ours, theirs = PipelineRepository(store), PipelineRepository(store)
    job = _job(database)
    candidate = job.to_json()
    winner_job = _ran(_job(database))
    winner_text = winner_job.to_json()
    assert winner_text != candidate
    seen: list[str] = []

    def publish_theirs_first(document: str) -> None:
        """Record the document; on the first call, let the other publisher win."""
        seen.append(document)
        if len(seen) == 1:
            _ = theirs.publish(winner_job, NAME)

    publication = ours.publish(job, NAME, validator=publish_theirs_first)
    assert publication.version == 1
    assert seen == [candidate, winner_text]
    assert [p.version for p in ours.list_versions(NAME)] == [1]


class _CountingDatabase(InMemoryArrowDatabase):
    """An in-memory database that counts reads of a record by id."""

    def __init__(self) -> None:
        """Start with no reads counted."""
        super().__init__()
        self.reads_by_id: int = 0

    def get_record_by_id(self, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 -- passes the base method's arguments and result through
        """Count the read, then read as the base class does."""
        self.reads_by_id += 1
        return super().get_record_by_id(*args, **kwargs)


def test_a_written_publication_is_validated_from_its_readback() -> None:
    """A written publication is validated from the write's own readback.

    A publish that writes reads storage no more with a validator than without, so a
    read after the write is resolved cannot fail a committed publication.
    """
    counts: list[int] = []
    for validator in (None, _ignore):
        store = _CountingDatabase()
        repository = PipelineRepository(store)
        _ = repository.publish(_job(InMemoryArrowDatabase()), NAME, validator=validator)
        counts.append(store.reads_by_id)
    assert counts[0] == counts[1]


def _ignore(document: str) -> None:
    """A validator that accepts every document."""


# ------------------------------------------------------- PipelineRepository.read_json


def test_read_json_is_what_the_validators_see() -> None:
    """``read_json`` gives, byte for byte, what the publish and load validators see.

    Checked for the latest version and for a named one.
    """
    database = InMemoryArrowDatabase()
    job = _job(database)
    repository = PipelineRepository(InMemoryArrowDatabase())
    published: list[str] = []
    _ = repository.publish(job, NAME, validator=published.append)
    loaded: list[str] = []
    _ = repository.load(NAME, database=database, validator=loaded.append)
    _ = repository.load(
        NAME, read_only=True, database=database, validator=loaded.append
    )
    assert repository.read_json(NAME) == published[0]
    assert repository.read_json(NAME, 1) == published[0]
    assert loaded == [published[0], published[0]]


def test_read_json_keeps_each_version_and_name_apart() -> None:
    """Several names and versions: a later publish never changes an earlier text."""
    repository = PipelineRepository(InMemoryArrowDatabase())
    other = ("reports", "weekly")
    first = _job(InMemoryArrowDatabase(), 1)
    v1 = repository.publish(first, NAME)
    text_v1 = repository.read_json(NAME)
    v2 = repository.publish(_job(InMemoryArrowDatabase(), 2), NAME)
    weekly = repository.publish(_job(InMemoryArrowDatabase(), 3), other)
    assert (v1.version, v2.version, weekly.version) == (1, 2, 1)
    assert repository.read_json(NAME, 1) == text_v1 == first.to_json()
    assert repository.read_json(NAME) == repository.read_json(NAME, 2)
    assert repository.read_json(NAME, 2) != text_v1
    assert repository.read_json(other) not in (text_v1, repository.read_json(NAME))
    assert json.loads(repository.read_json(other))["bindings"]["sources"]
    assert repository.read_json(other, 1) == repository.read_json(other)


def test_read_json_refuses_as_publication_does() -> None:
    """The same errors as ``publication``: ``KeyError`` and ``ValueError``."""
    repository = PipelineRepository(InMemoryArrowDatabase())
    _ = repository.publish(_job(InMemoryArrowDatabase()), NAME)
    for bad in ((("reports", "missing"), None), (NAME, 2)):
        with pytest.raises(KeyError):
            _ = repository.publication(*bad)
        with pytest.raises(KeyError):
            _ = repository.read_json(*bad)
    for bad_version in (0, -1, True, "1"):
        with pytest.raises(ValueError):
            _ = repository.publication(NAME, bad_version)  # pyright: ignore[reportArgumentType]
        with pytest.raises(ValueError):
            _ = repository.read_json(NAME, bad_version)  # pyright: ignore[reportArgumentType]


# ------------------------------------------- SideEffectJobNode.invocation_log_database

DELIVERED: list[int] = []


def _deliver(x: int, y: int, ctx: Any) -> None:
    """A side effect: record the sum."""
    DELIVERED.append(x + y)


def _tap_job(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """A job with one side-effect node ``tap`` over a two-tag, two-data source."""
    tap = tap_pod(_deliver)
    assert isinstance(tap, SideEffectPod)
    job = PipelineJob(name=("reports", "taps"), database=database)
    with job:
        _ = tap.process(_source(1), label="tap")
    return job


def _tables(database: InMemoryArrowDatabase) -> dict[tuple[str, ...], Any]:
    """Every table of ``database``, by path."""
    return {
        path: database.get_all_records(path) for path in database.list_table_paths()
    }


def test_a_side_effect_node_gives_its_invocation_log_database() -> None:
    """``None`` before databases are attached; the job's view after; read-only."""
    unattached = _tap_job(None)
    node = unattached.nodes["tap"]
    assert isinstance(node, SideEffectJobNode)
    assert node.invocation_log_database is None
    database = InMemoryArrowDatabase()
    job = _tap_job(database)
    node = job.nodes["tap"]
    assert isinstance(node, SideEffectJobNode)
    view = node.invocation_log_database
    assert isinstance(view, InMemoryArrowDatabase)
    assert view.base_path == ("reports", "taps")
    with pytest.raises(AttributeError):
        node.invocation_log_database = database  # pyright: ignore[reportAttributeAccessIssue]
    node.attach_databases(None)
    assert node.invocation_log_database is None


def test_a_load_only_run_leaves_the_invocation_log_unchanged() -> None:
    """A load-only run delivers nothing and leaves every table and the accessor as is."""
    DELIVERED.clear()
    database = InMemoryArrowDatabase()
    job = _tap_job(database)
    _ = job.run()
    assert sorted(DELIVERED) == [2, 3]
    node = job.nodes["tap"]
    assert isinstance(node, SideEffectJobNode)
    log = node.invocation_log_database
    assert log is not None
    before = _tables(database)
    assert before
    _ = job.run(load_only=True)
    assert node.invocation_log_database is log
    after = _tables(database)
    assert after.keys() == before.keys()
    for path, table in before.items():
        assert after[path] is not None and table is not None
        assert after[path].equals(table), path
    assert sorted(DELIVERED) == [2, 3]


class _HidingDatabase(InMemoryArrowDatabase):
    """An in-memory database whose record lookups can be made to find nothing."""

    def __init__(self) -> None:
        """Start with lookups working."""
        super().__init__()
        self.hide_records: bool = False

    def get_record_by_id(self, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 -- passes the base method's arguments and result through
        """Find nothing while ``hide_records`` is set; otherwise read as the base."""
        if self.hide_records:
            return None
        return super().get_record_by_id(*args, **kwargs)


def test_an_unreadable_equivalent_publication_is_not_returned_unchecked() -> None:
    """A listed publication whose document cannot be read is refused, not returned.

    With a validator, a republish of an equivalent job must check the stored
    document; when it cannot be read, the publish raises instead.
    """
    store = _HidingDatabase()
    repository = PipelineRepository(store)
    job = _job(InMemoryArrowDatabase())
    _ = repository.publish(job, NAME)
    _ = job.run()
    store.hide_records = True
    with pytest.raises(RuntimeError, match="cannot be read"):
        _ = repository.publish(job, NAME, validator=_ignore)
    # Without a validator nothing needs reading: the publication is returned.
    assert repository.publish(job, NAME).version == 1
