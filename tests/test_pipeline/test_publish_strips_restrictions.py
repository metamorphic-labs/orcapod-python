"""Publishing a restricted job publishes the unrestricted pipeline (ITL-2255).

A restriction (``where``, ``limit=``) is part of no identity, so runs of one pipeline
over different subsets publish one version. ``keep_restrictions=True`` publishes the
restricted form; a restriction that defines its source is always kept.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from pathlib import Path
from typing import Any, ClassVar, cast, final

import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.errors import InconsistentSourceError
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.pipeline import PipelineRepository, serialization
from orcapod.pipeline.serialization import config_without_run_restrictions
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ListSource, SpiralDBTableSource
from orcapod.types import Condition, col
from tests.test_databases import fake_spiral_sdk

_KEYS = pa.schema([pa.field("g", pa.int64(), False), pa.field("k", pa.int64(), False)])
_SCHEMA = pa.schema(
    [*_KEYS, pa.field("x", pa.int64(), False), pa.field("w", pa.int64(), False)]
)
_ROWS: dict[str, Any] = {
    "g": [0, 0, 1, 1, 2, 2],
    "k": [0, 1, 2, 3, 4, 5],
    "x": [1, 2, 3, 4, 5, 6],
    "w": [10, 20, 30, 40, 50, 60],
}


@function_pod(output_keys="total")
def total(x: int, w: int) -> int:
    return x + w


@pytest.fixture(params=("memory", "delta", "spiral"))
def repository_database(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[Callable[[], ArrowDatabaseProtocol]]:
    """A SpiralDB table ``p1.d1.units`` (fake SDK) and a way to open a repository."""
    with ExitStack() as cleanup:
        cleanup.enter_context(fake_spiral_sdk.install(tmp_path / "spiral"))
        table = fake_spiral_sdk.ExternalProject("p1").create_table(
            "d1.units", key_schema=_KEYS
        )
        table.write(pa.Table.from_pydict(_ROWS, schema=_SCHEMA))
        table.record(_SCHEMA)
        if request.param == "memory":
            memory = InMemoryArrowDatabase()
            yield lambda: memory.at()
        elif request.param == "delta":
            yield lambda: DeltaTableDatabase(str(tmp_path / "delta"))
        else:

            def open_spiral() -> ConnectorArrowDatabase:
                connector = SpiralDBKeyedConnector("p", "pipelines", writable=True)
                cleanup.callback(connector.close)
                return ConnectorArrowDatabase(connector)

            yield open_spiral


def _units(**kwargs: Any) -> SpiralDBTableSource:
    return SpiralDBTableSource(
        project_id="p1",
        dataset="d1",
        table_name="units",
        tag_only_columns=True,
        **kwargs,
    )


def _slot(job: PipelineJob) -> str:
    (name,) = [n for n, node in job.nodes.items() if isinstance(node, SourceJobNode)]
    return name


def _job(source: SpiralDBTableSource, label: str = "total") -> PipelineJob:
    job = PipelineJob(name="daily", database=InMemoryArrowDatabase())
    with job:
        total.pod(source, label=label)
    return job


def _run(job: PipelineJob, use_async: bool) -> None:
    if use_async:
        asyncio.run(job.run_async())
    else:
        job.run()


def _saved_source(repository: PipelineRepository, version: int) -> dict[str, Any]:
    """The one saved source config of a publication, read through a loaded job."""
    loaded = repository.load("daily", ver=version)
    (config,) = [
        source.to_config()
        for source in loaded.sources.values()
        if isinstance(source, SpiralDBTableSource)
    ]
    return config


_SUBSETS: list[dict[str, Any]] = [
    {"g": 0},
    {"g": 1, "k": 2},
    {"k": 4, "g": 2},
]


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_subsets_published_in_turn_are_one_version(
    repository_database: Callable[[], ArrowDatabaseProtocol],
    use_async: bool,
    reverse: bool,
) -> None:
    units = _units()
    subsets = list(reversed(_SUBSETS)) if reverse else _SUBSETS
    job = _job(units.where(**subsets[0]))
    slot = _slot(job)
    repository = PipelineRepository(repository_database())
    publications = []
    for index, subset in enumerate(subsets):
        if index:
            job.bind({slot: units.where(**subset)})
        _run(job, use_async)
        publications.append(repository.publish(job, description=f"subset {index}"))
    assert [p.version for p in publications] == [1, 1, 1]
    assert len({p.job_hash for p in publications}) == 1
    # The first publication's metadata is kept.
    assert {p.description for p in publications} == {"subset 0"}
    assert [p.version for p in repository.list_versions("daily")] == [1]


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_a_range_and_a_limit_are_stripped_too(
    repository_database: Callable[[], ArrowDatabaseProtocol], use_async: bool
) -> None:
    units = _units()
    repository = PipelineRepository(repository_database())
    restricted = [
        units.where(col("k") >= 1, col("k") < 4),
        _units(where={"g": 1}, limit=1),
        _units(limit=2).where(col("g").is_in([0, 2])),
    ]
    job = _job(restricted[0])
    slot = _slot(job)
    versions = []
    for index, source in enumerate(restricted):
        if index:
            job.bind({slot: source})
        _run(job, use_async)
        versions.append(repository.publish(job).version)
    assert versions == [1, 1, 1]
    config = _saved_source(repository, 1)
    assert config["where"] == {}
    assert config["limit"] is None


def test_a_stripped_publication_is_the_unrestricted_jobs(
    repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    units = _units()
    repository = PipelineRepository(repository_database())
    restricted = _job(units.where(g=1, k=3))
    restricted.run()
    first = repository.publish(restricted)
    unrestricted = _job(units)
    unrestricted.run()
    second = repository.publish(unrestricted)
    assert (first.version, second.version) == (1, 1)
    assert first.job_hash == second.job_hash


def test_the_loaded_publication_reads_the_unrestricted_source(
    repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    job = _job(_units().where(g=0))
    job.run()
    repository = PipelineRepository(repository_database())
    publication = repository.publish(job)
    loaded = PipelineRepository(repository_database()).load(
        "daily", ver=publication.version
    )
    (source,) = loaded.sources.values()
    assert isinstance(source, SpiralDBTableSource)
    assert source.condition.is_empty
    assert source.row_limit is None
    assert not source.restriction_defines_source
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [
        0,
        1,
        2,
        3,
        4,
        5,
    ]
    loaded.run()
    rows = loaded.nodes["total"].as_table().sort_by("k")
    assert rows["total"].to_pylist() == [11, 22, 33, 44, 55, 66]


@pytest.mark.parametrize("keep_first", [True, False], ids=["kept-first", "kept-last"])
def test_keep_restrictions_publishes_a_version_of_its_own(
    repository_database: Callable[[], ArrowDatabaseProtocol], keep_first: bool
) -> None:
    units = _units()
    job = _job(units.where(g=1, k=2))
    job.run()
    repository = PipelineRepository(repository_database())
    order = [True, False] if keep_first else [False, True]
    publications = {
        keep: repository.publish(job, keep_restrictions=keep) for keep in order
    }
    assert sorted(p.version for p in publications.values()) == [1, 2]
    assert publications[True].job_hash == publications[False].job_hash
    # The kept publication saves the restriction as PipelineJob.save writes it.
    kept = _saved_source(repository, publications[True].version)
    assert Condition.from_config(kept["where"]) == Condition.of(g=1, k=2)
    stripped = _saved_source(repository, publications[False].version)
    assert stripped["where"] == {}
    loaded = PipelineRepository(repository_database()).load(
        "daily", ver=publications[True].version
    )
    (source,) = loaded.sources.values()
    assert isinstance(source, SpiralDBTableSource)
    assert source.condition == Condition.of(k=2, g=1)
    assert source.as_table()["k"].to_pylist() == [2]
    # Publishing the same restricted job again keeps its version.
    again = repository.publish(job, keep_restrictions=order[-1])
    assert again.version == 2


@pytest.mark.parametrize("value", [1, "yes", None])
def test_keep_restrictions_takes_a_bool_only(value: Any) -> None:
    job = PipelineJob(name="daily", database=InMemoryArrowDatabase())
    repository = PipelineRepository(InMemoryArrowDatabase())
    with pytest.raises(TypeError, match="keep_restrictions must be True or False"):
        repository.publish(job, keep_restrictions=value)


def test_publication_keeps_a_custom_sources_fixed_predicate_and_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @final
    class FixedSubsetSource(ListSource):
        SOURCE_KIND: ClassVar[str] = "test_fixed_subset"
        SOURCE_VERSION: ClassVar[int] = 1

        def __init__(self, where: int, limit: int) -> None:
            self.where = where
            self.limit = limit
            super().__init__("x", list(range(where, 5))[:limit])

        @override
        def to_config(self, db_registry: object = None) -> dict[str, Any]:
            return {
                **super().to_config(db_registry),
                "where": self.where,
                "limit": self.limit,
            }

        @classmethod
        @override
        def from_config(
            cls, config: dict[str, Any], db_registry: object = None
        ) -> FixedSubsetSource:
            return cls(config["where"], config["limit"])

    monkeypatch.setattr(
        serialization, "SOURCE_REGISTRY", serialization.SOURCE_REGISTRY.copy()
    )
    serialization.register_source(FixedSubsetSource.SOURCE_KIND, FixedSubsetSource)
    source = FixedSubsetSource(where=2, limit=1)
    with PipelineJob("daily", InMemoryArrowDatabase()) as job:
        _ = source.map_data(x="reading", label="readings")
    repository = PipelineRepository(InMemoryArrowDatabase())
    publication = repository.publish(job)
    (loaded,) = repository.load("daily", ver=publication.version).sources.values()
    assert isinstance(loaded, FixedSubsetSource)
    assert loaded.to_config() == source.to_config()
    assert loaded.as_table()["x"].to_pylist() == [2]


# --- a restriction that defines its source ---------------------------------------


def _library_table(**extra: Any) -> SpiralDBTableSource:
    """A dataset defined as rows of a larger table, with its own name."""
    return _units(
        where=Condition.of(g=1) & (col("k") >= 2),
        source_id="library_units",
        restriction_defines_source=True,
        **extra,
    )


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("run_where", [{"k": 3}, {"k": 2}], ids=["k3", "k2"])
def test_a_defining_restriction_is_kept_and_run_restrictions_stripped(
    repository_database: Callable[[], ArrowDatabaseProtocol],
    use_async: bool,
    run_where: dict[str, int],
) -> None:
    library = _library_table()
    assert library.restriction_defines_source
    job = _job(library)
    slot = _slot(job)
    repository = PipelineRepository(repository_database())
    _run(job, use_async)
    first = repository.publish(job)
    narrowed = library.where(**run_where)
    assert narrowed.restriction_defines_source
    job.bind({slot: narrowed})
    _run(job, use_async)
    second = repository.publish(job)
    assert (first.version, second.version) == (1, 1)
    loaded = PipelineRepository(repository_database()).load("daily", ver=1)
    (source,) = loaded.sources.values()
    assert isinstance(source, SpiralDBTableSource)
    assert source.restriction_defines_source
    assert source.source_id == library.source_id
    assert source.condition == library.condition
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [2, 3]


@pytest.mark.parametrize("with_where", [False, True], ids=["limit", "where_and_limit"])
def test_a_defining_limit_is_kept(
    repository_database: Callable[[], ArrowDatabaseProtocol],
    with_where: bool,
) -> None:
    library = _units(
        where={"g": 1} if with_where else None,
        limit=1,
        source_id="first_unit",
        restriction_defines_source=True,
    )
    first_key = 2 if with_where else 0
    assert library.as_table()["k"].to_pylist() == [first_key]
    job = _job(library)
    job.run()
    repository = PipelineRepository(repository_database())
    publication = repository.publish(job)
    config = _saved_source(repository, publication.version)
    assert config["where"] == library.condition.to_config()
    assert config["limit"] == 1
    loaded = PipelineRepository(repository_database()).load("daily")
    (source,) = loaded.sources.values()
    assert isinstance(source, SpiralDBTableSource)
    assert source.row_limit == 1
    assert source.restriction_defines_source
    assert source.condition == library.condition
    assert source.as_table()["k"].to_pylist() == [first_key]

    # The next key matches the defining predicate but lies outside the first row.
    with pytest.raises(ValueError, match="limit defines the dataset"):
        _ = library.where(k=first_key + 1)
    effective = library.condition.combined(Condition.of(k=first_key + 1))
    with pytest.raises(ValueError, match="limit defines the dataset"):
        _ = SpiralDBTableSource.from_config({**config, "where": effective.to_config()})


def test_a_change_of_definition_is_a_new_version(
    repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    repository = PipelineRepository(repository_database())
    job = _job(_units().where(g=0))
    job.run()
    versions = [repository.publish(job).version]
    # Another step label: a change of the saved document.
    relabelled = _job(_units().where(g=1), label="sums")
    relabelled.run()
    versions.append(repository.publish(relabelled).version)
    # Another defining restriction under one name: another dataset.
    for where in ({"g": 0}, {"g": 2}):
        defined = _job(
            _units(where=where, source_id="library", restriction_defines_source=True),
            label="sums",
        )
        defined.run()
        versions.append(repository.publish(defined).version)
    assert versions == [1, 2, 3, 4]


def test_a_saved_job_keeps_the_definition_apart_from_a_run_restriction(
    tmp_path: Path,
) -> None:
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject("p1").create_table(
            "d1.units", key_schema=_KEYS
        )
        table.write(pa.Table.from_pydict(_ROWS, schema=_SCHEMA))
        table.record(_SCHEMA)
        library = _library_table(max_scan_bytes=4096)
        narrowed = library.where(k=3)
        config = narrowed.to_config()
        assert config["max_scan_bytes"] == 4096
        assert Condition.from_config(config["where"]) == narrowed.condition
        assert config["defining_restriction"] == {
            "where": library.condition.to_config(),
            "limit": None,
        }
        rebuilt = SpiralDBTableSource.from_config(config)
        assert rebuilt.condition == narrowed.condition
        assert rebuilt.restriction_defines_source
        assert rebuilt.to_config() == config
        assert rebuilt.as_table()["k"].to_pylist() == [3]
        # Only the definition is left once the run restriction is taken out.
        defined = SpiralDBTableSource.from_config(
            config_without_run_restrictions(config)
        )
        assert defined.condition == library.condition
        assert defined.to_config()["max_scan_bytes"] == 4096
        # An ordinary source writes no definition entry, as before.
        assert "defining_restriction" not in _units(where={"g": 0}).to_config()
        # A saved limit that is not the definition's is refused.
        with pytest.raises(ValueError, match="restriction that defines it"):
            SpiralDBTableSource.from_config({**config, "limit": 2})


@pytest.mark.parametrize(
    "replacement",
    ["no_definition", "definition_beneath_a_run_restriction"],
)
def test_a_restoration_needs_the_saved_definition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replacement: str
) -> None:
    """Review item on PR 770: equal current rows do not restore a saved definition.

    A replacement bound for an unavailable saved source restores the saved binding
    only when it holds the same defining restriction, not merely the same rows.
    """
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject("p1").create_table(
            "d1.units", key_schema=_KEYS
        )
        table.write(pa.Table.from_pydict(_ROWS, schema=_SCHEMA))
        table.record(_SCHEMA)
        library = _library_table()
        if replacement == "no_definition":
            stand_in = _units(where=library.condition, source_id="library_units")
            assert not stand_in.restriction_defines_source
        else:
            stand_in = _units(
                where={"g": 1},
                source_id="library_units",
                restriction_defines_source=True,
            ).where(col("k") >= 2)
        # Same kind, identity and current rows as the saved source.
        assert stand_in.source_id == library.source_id
        assert stand_in.content_hash() == library.content_hash()
        assert stand_in.condition == library.condition
        database = InMemoryArrowDatabase()
        with PipelineJob("daily", database) as original:
            _ = library.map_data(x="reading", w="mass", label="first")
        path = tmp_path / "daily.json"
        original.save(path)
        with monkeypatch.context() as patch:
            patch.setattr(
                "orcapod.pipeline.serialization.resolve_source_from_config",
                lambda _: None,
            )
            restored = PipelineJob.load(path, database)
        slot = _slot(restored)
        restored.bind(sources={slot: stand_in})
        with (
            restored,
            pytest.raises(InconsistentSourceError, match="not as captured"),
        ):
            _ = restored.nodes["first"].map_data(reading="value", label="next")

        restored.bind(sources={slot: library})
        with restored:
            _ = restored.nodes["first"].map_data(reading="value", label="next")
        published = PipelineRepository(InMemoryArrowDatabase()).publish(restored)
        assert published.version == 1


def test_a_defining_restriction_needs_a_name_and_a_restriction(
    tmp_path: Path,
) -> None:
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject("p1").create_table(
            "d1.units", key_schema=_KEYS
        )
        table.write(pa.Table.from_pydict(_ROWS, schema=_SCHEMA))
        table.record(_SCHEMA)
        with pytest.raises(ValueError, match="needs a source_id"):
            _units(where={"g": 0}, restriction_defines_source=True)
        with pytest.raises(ValueError, match="needs where= or limit="):
            _units(source_id="library", restriction_defines_source=True)
        with pytest.raises(TypeError, match="must be True or False"):
            _units(
                where={"g": 0},
                source_id="library",
                restriction_defines_source=1,  # pyright: ignore[reportArgumentType]
            )


def test_nested_source_configs_lose_their_run_restrictions() -> None:
    inner = {
        "source_type": "spiraldb_table",
        "where": {"g": 0},
        "limit": 4,
        "asof": 7,
    }
    defined = {
        **inner,
        "source_type": "spiraldb_table",
        "defining_restriction": {"where": {"k": 1}, "limit": None},
    }
    config: dict[str, Any] = {
        "source_type": "derived",
        "origin": {"source_type": "cached", "inner_source": inner},
        "other": defined,
    }
    stripped = config_without_run_restrictions(config)
    assert stripped["origin"]["inner_source"] == {
        "source_type": "spiraldb_table",
        "where": {},
        "limit": None,
        "asof": 7,
    }
    # Only the nested source keys are walked; the input is unchanged.
    assert stripped["other"] is defined
    assert config["origin"]["inner_source"]["where"] == {"g": 0}
    top = config_without_run_restrictions(defined)
    assert (top["where"], top["limit"], top["asof"]) == ({"k": 1}, None, 7)
    assert json.dumps(top["defining_restriction"]) == json.dumps(
        defined["defining_restriction"]
    )
