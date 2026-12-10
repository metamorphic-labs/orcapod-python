"""A publication's job hash is the identity of its leaf nodes (ITL-2168)."""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pytest

from orcapod import (
    PipelineJob,
    PipelinePublication,
    PipelinePublicationConflictError,
    PipelineRepository,
    SourceNode,
    function_pod,
)
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import OrcapodDatabaseReadError, TableListingNotSupportedError
from orcapod.hashing.labelled_hash import canonical_json
from orcapod.operators import Join
from orcapod.pipeline.repository import (
    PIPELINE_DOCUMENT_HASH_LABEL,
    PIPELINE_IDENTITY_HASH_LABEL,
)
from orcapod.sources import ArrowTableSource, CSVSource, DictSource
from orcapod.types import ContentHash, Schema


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y


@function_pod(output_keys="total")
def add_nullable(x: int | None, y: int | None) -> int:
    return (x or 0) + (y or 0)


@function_pod(output_keys="difference")
def subtract(x: int, y: int) -> int:
    return x - y


def _rows() -> list[dict[str, Any]]:
    return [
        {"group": "a", "trial": 1, "x": 1, "y": 10},
        {"group": "b", "trial": 2, "x": 2, "y": 20},
    ]


def _source(source_id: str = "measurements") -> DictSource:
    return DictSource(
        data=_rows(),
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=source_id,
    )


def _job(build: Callable[[], object], name: str = "daily") -> PipelineJob:
    job = PipelineJob(name=name, database=InMemoryArrowDatabase())
    with job:
        _ = build()
    return job


def _hash(job: PipelineJob) -> str:
    """Publish the job to a fresh repository and return its job hash."""
    return PipelineRepository(InMemoryArrowDatabase()).publish(job).job_hash


def test_the_job_hash_carries_the_identity_label() -> None:
    job = _job(lambda: add.pod(_source(), label="total"))
    assert _hash(job).startswith(f"{PIPELINE_IDENTITY_HASH_LABEL}:")


def test_relabelling_a_node_leaves_the_hash_unchanged() -> None:
    first = _job(lambda: add.pod(_source(), label="total"))
    relabelled = _job(lambda: add.pod(_source(), label="sum"))
    assert sorted(first.nodes) != sorted(relabelled.nodes)
    assert _hash(first) == _hash(relabelled)


def test_the_pipeline_name_leaves_the_hash_unchanged() -> None:
    first = _job(lambda: add.pod(_source(), label="total"), name="daily")
    renamed = _job(lambda: add.pod(_source(), label="total"), name="weekly")
    assert _hash(first) == _hash(renamed)


def test_building_after_other_pipelines_leaves_the_hash_unchanged() -> None:
    def build() -> None:
        source = _source()
        _ = add.pod(source)
        _ = subtract.pod(source)

    first = _job(build)
    for index in range(3):
        _ = _job(build, name=f"other_{index}")
    later = _job(build)
    # Automatic labels may follow what the process built before; the hash does not.
    assert _hash(first) == _hash(later)


def test_several_nodes_in_any_encounter_order_give_one_hash() -> None:
    """The hash sorts the nodes: reversing the compiled node order changes nothing."""

    def build() -> None:
        source = _source()
        _ = add.pod(source, label="add")
        _ = subtract.pod(source, label="subtract")

    job = _job(build)
    before = _hash(job)
    compiled = job._persistent_node_map  # pyright: ignore[reportPrivateUsage]
    assert len(compiled) == 3
    reversed_map = dict(reversed(list(compiled.items())))
    assert list(reversed_map) != list(compiled)
    with patch.object(job, "_persistent_node_map", reversed_map):
        assert _hash(job) == before


def test_a_second_leaf_changes_the_hash() -> None:
    one = _job(lambda: add.pod(_source(), label="add"))

    def two_leaves() -> None:
        source = _source()
        _ = add.pod(source, label="add")
        _ = subtract.pod(source, label="subtract")

    assert _hash(one) != _hash(_job(two_leaves))


def _shifted(original: ContentHash) -> ContentHash:
    return ContentHash(
        method=original.method, digest=bytes(b ^ 0xFF for b in original.digest)
    )


@pytest.mark.parametrize("chain", ["content_hash", "pipeline_hash", "node_hash"])
def test_a_change_in_each_identity_chain_of_a_leaf_changes_the_hash(
    chain: str,
) -> None:
    job = _job(lambda: add.pod(_source(), label="total"))
    before = _hash(job)
    original = getattr(FunctionJobNode, chain)

    def changed(self: FunctionJobNode, *args: Any, **kwargs: Any) -> ContentHash:
        return _shifted(original(self, *args, **kwargs))

    with patch.object(FunctionJobNode, chain, changed):
        after = _hash(job)
    assert after != before


def test_a_content_only_change_changes_the_hash() -> None:
    """Other key columns: another content hash, same pipeline and node hash."""
    table = pa.table(
        {
            "group": ["a", "b"],
            "trial": [1, 2],
            "x": [1, 2],
            "y": [10, 20],
        },
        schema=pa.schema(
            [
                pa.field("group", pa.large_string(), nullable=False),
                pa.field("trial", pa.int64(), nullable=False),
                pa.field("x", pa.int64(), nullable=False),
                pa.field("y", pa.int64(), nullable=False),
            ]
        ),
    )

    def build(record_id_columns: tuple[str, ...]) -> Callable[[], object]:
        def inner() -> None:
            source = ArrowTableSource(
                table,
                tag_columns=["group", "trial"],
                tag_only_columns=True,
                source_id="measurements",
                record_id_columns=record_id_columns,
            )
            _ = add.pod(source, label="total")

        return inner

    by_position = _job(build(()))
    by_key = _job(build(("group", "trial")))
    left = by_position.nodes["total"]
    right = by_key.nodes["total"]
    assert left.pipeline_hash() == right.pipeline_hash()
    assert left.node_hash() == right.node_hash()
    assert left.content_hash() != right.content_hash()
    assert _hash(by_position) != _hash(by_key)


def test_a_node_only_change_changes_the_hash() -> None:
    """Another unbound slot name: same pipeline hash, another node hash."""

    def build(slot_name: str) -> Callable[[], object]:
        def inner() -> None:
            slot = SourceNode(
                name=slot_name,
                tag_schema=Schema({}),
                data_schema=Schema({"x": int, "y": int}),
            )
            _ = add.pod(slot, label="total")

        return inner

    first = _job(build("measurements"))
    second = _job(build("readings"))
    left = first.nodes["total"]
    right = second.nodes["total"]
    assert left.pipeline_hash() == right.pipeline_hash()
    assert left.node_hash() != right.node_hash()
    assert _hash(first) != _hash(second)


def test_an_unbound_leaf_publishes_with_a_defined_hash() -> None:
    def build() -> None:
        slot = SourceNode(
            name="measurements",
            tag_schema=Schema({}),
            data_schema=Schema({"x": int, "y": int}),
        )
        _ = add.pod(slot, label="total")

    assert _hash(_job(build)) == _hash(_job(build))


def _without_operator(job: PipelineJob, label: str, path: Path) -> PipelineJob:
    """Save the job, remove one operator node from the document, load it again.

    No job built in a session holds a source that nothing reads; a saved job can.
    """
    document = json.loads(job._saved_text())  # pyright: ignore[reportPrivateUsage]
    nodes = document["pipeline"]["nodes"]
    removed = next(key for key, node in nodes.items() if node["label"] == label)
    del nodes[removed]
    document["pipeline"]["edges"] = [
        edge for edge in document["pipeline"]["edges"] if removed not in edge
    ]
    for field in ("node_job_content_hashes", "expected_rows"):
        if isinstance(document["run"].get(field), dict):
            _ = document["run"][field].pop(label, None)
    path.write_text(json.dumps(document), encoding="utf-8")
    return PipelineJob.load(path, database=InMemoryArrowDatabase())


def test_a_bound_source_that_nothing_reads_enters_the_hash(tmp_path: Path) -> None:
    csv = tmp_path / "extra.csv"
    _ = csv.write_text("group,trial,z\na,1,3\n", encoding="utf-8")

    def build(extra_id: str) -> Callable[[], object]:
        def inner() -> None:
            _ = add.pod(_source(), label="total")
            extra = CSVSource(
                str(csv),
                tag_columns=["group", "trial"],
                tag_only_columns=True,
                source_id=extra_id,
            )
            _ = extra.map_data(z="w", label="reader")

        return inner

    first = _without_operator(_job(build("extra")), "reader", tmp_path / "a.json")
    other = _without_operator(_job(build("other")), "reader", tmp_path / "b.json")
    assert sorted(first.nodes) == ["extra", "measurements", "total"]
    assert len(first._graph_edges) == 1  # pyright: ignore[reportPrivateUsage]
    baseline = _hash(_job(lambda: add.pod(_source(), label="total")))
    assert len({baseline, _hash(first), _hash(other)}) == 3


def test_a_bound_slot_upstream_of_an_unbound_leaf_enters_the_hash() -> None:
    """A join of a bound and an unbound slot: the bound source still counts."""
    table = pa.table(
        {"group": ["a"], "trial": [1], "x": [1]},
        schema=pa.schema(
            [
                pa.field("group", pa.large_string(), nullable=False),
                pa.field("trial", pa.int64(), nullable=False),
                pa.field("x", pa.int64(), nullable=False),
            ]
        ),
    )

    def left_source(record_id_columns: tuple[str, ...]) -> ArrowTableSource:
        return ArrowTableSource(
            table,
            tag_columns=["group", "trial"],
            tag_only_columns=True,
            source_id="left",
            record_id_columns=record_id_columns,
        )

    def build(record_id_columns: tuple[str, ...]) -> Callable[[], object]:
        def inner() -> None:
            left = left_source(record_id_columns)
            right = SourceNode(
                name="right",
                tag_schema=Schema({"group": str, "trial": int}),
                data_schema=Schema({"y": int}),
            )
            _ = left.join(right, label="joined")

        return inner

    by_position = _job(build(()))
    by_key = _job(build(("group", "trial")))
    joined = (by_position.nodes["joined"], by_key.nodes["joined"])
    assert joined[0].pipeline_hash() == joined[1].pipeline_hash()
    assert joined[0].node_hash() == joined[1].node_hash()
    assert (
        by_position.nodes["left"].content_hash() != by_key.nodes["left"].content_hash()
    )
    assert _hash(by_position) != _hash(by_key)

    # Rebinding the bound slot of one job to the other source changes it too.
    before = _hash(by_position)
    by_position.bind(sources={"left": left_source(("group", "trial"))})
    assert _hash(by_position) != before
    assert _hash(by_position) == _hash(by_key)


def test_same_identity_with_another_saved_document_is_a_new_version() -> None:
    """Deduplication compares the saved document; the job hash is shared."""
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    first = repository.publish(_job(lambda: add.pod(_source(), label="total")))
    same = repository.publish(_job(lambda: add.pod(_source(), label="total")))
    assert same == first

    relabelled = repository.publish(_job(lambda: add.pod(_source(), label="sum")))
    assert relabelled.version == 2
    assert relabelled.job_hash == first.job_hash
    assert relabelled.function_nodes == ("sum",)

    elsewhere = PipelineJob(name="daily", database=InMemoryArrowDatabase().at("x"))
    with elsewhere:
        _ = add.pod(_source(), label="sum")
    moved = repository.publish(elsewhere)
    assert moved.job_hash == first.job_hash
    assert moved.version == 3


def test_a_race_winner_of_one_identity_and_another_document_is_a_conflict() -> None:
    """The committed row must match the saved document, not only the job hash."""
    store = InMemoryArrowDatabase()
    winner = PipelineRepository(store)
    loser = PipelineRepository(store)
    winning = _job(lambda: add.pod(_source(), label="total"))
    losing = _job(lambda: add.pod(_source(), label="sum"))
    read_latest = loser._latest  # pyright: ignore[reportPrivateUsage]
    won: list[PipelinePublication] = []

    def winner_publishes_first(
        name: tuple[str, ...], *, for_publish: bool
    ) -> dict[str, object] | None:
        latest = read_latest(name, for_publish=for_publish)
        won.append(winner.publish(winning))
        return latest

    with (
        patch.object(loser, "_latest", side_effect=winner_publishes_first),
        pytest.raises(PipelinePublicationConflictError),
    ):
        _ = loser.publish(losing)
    assert won[0].version == 1
    assert loser.list_versions("daily") == won
    second = loser.publish(losing)
    assert (second.version, second.job_hash) == (2, won[0].job_hash)


def _stored_hashes(store: InMemoryArrowDatabase) -> list[tuple[int, str, str]]:
    """Read each stored publication's version, job hash and document hash."""
    table = store.get_all_records(("_pipeline_repository", "prdb_v2"))
    assert table is not None
    rows = table.select(["version", "job_hash", "document_hash"]).to_pylist()
    return sorted(
        (row["version"], row["job_hash"], row["document_hash"]) for row in rows
    )


def test_a_relabel_or_database_binding_changes_the_document_hash_only() -> None:
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    _ = repository.publish(_job(lambda: add.pod(_source(), label="total")))
    _ = repository.publish(_job(lambda: add.pod(_source(), label="sum")))
    elsewhere = PipelineJob(name="daily", database=InMemoryArrowDatabase().at("x"))
    with elsewhere:
        _ = add.pod(_source(), label="sum")
    _ = repository.publish(elsewhere)
    stored = _stored_hashes(store)
    assert [version for version, _, _ in stored] == [1, 2, 3]
    assert len({job_hash for _, job_hash, _ in stored}) == 1
    assert len({document for _, _, document in stored}) == 3
    assert all(
        document.startswith(f"{PIPELINE_DOCUMENT_HASH_LABEL}:")
        for _, _, document in stored
    )


def _joined_rows(source_id: str, column: str) -> DictSource:
    return DictSource(
        data=[{"group": "a", "trial": 1, column: 1}],
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=source_id,
    )


def test_the_document_hash_ignores_versions_run_fields_and_edge_order() -> None:
    """The comparable document leaves out exactly the advisory fields."""

    def build() -> None:
        joined = _joined_rows("left", "x").join(_joined_rows("right", "y"))
        _ = add.pod(joined, label="total")

    job = _job(build)
    job.run()
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    first = repository.publish(job)
    original = json.loads(job._saved_text())  # pyright: ignore[reportPrivateUsage]
    edges = original["pipeline"]["edges"]
    assert len(edges) == 3
    changed = json.loads(json.dumps(original))
    changed["orcapod_version"] = "0.0.0"
    changed["pipeline"]["orcapod_version"] = "0.0.0"
    changed["pipeline"]["edges"] = list(reversed(edges))
    slot = sorted(original["bindings"]["sources"])[0]
    changed["run"].update(
        run_id="another",
        status="pending",
        unbound_sources=[slot],
        expected_rows={"total": 99},
    )
    for field in ("run_id", "status", "unbound_sources", "expected_rows"):
        assert changed["run"][field] != original["run"].get(field), field
    assert changed["pipeline"]["edges"] != edges
    with patch.object(job, "_saved_text", return_value=json.dumps(changed)):
        assert repository.publish(job) == first
    changed["run"]["node_job_content_hashes"] = {}
    with patch.object(job, "_saved_text", return_value=json.dumps(changed)):
        second = repository.publish(job)
    assert (second.version, second.job_hash) == (2, first.job_hash)


_READS = ("get_all_records", "get_record_by_id", "get_records_with_column_value")


@pytest.mark.parametrize(
    "access", ["list", "versions", "load_latest", "load_pinned", "publish"]
)
def test_a_repository_table_of_the_earlier_layout_is_reported_not_read(
    caplog: pytest.LogCaptureFixture, access: str
) -> None:
    store = InMemoryArrowDatabase()
    old_path = ("_pipeline_repository", "prdb_v1")
    old = pa.table({"__record_id": [b"old"], "pipeline_name": ['["daily"]']})
    store.add_records(old_path, old, "__record_id")
    store.flush()
    repository = PipelineRepository(store)
    read_paths: list[tuple[str, ...]] = []

    def spy(method: str) -> Callable[..., Any]:
        original = getattr(store, method)

        def read(path: tuple[str, ...], *args: Any, **kwargs: Any) -> Any:
            read_paths.append(path)
            return original(path, *args, **kwargs)

        return read

    with ExitStack() as stack:
        for method in _READS:
            _ = stack.enter_context(patch.object(store, method, spy(method)))
        _ = stack.enter_context(caplog.at_level(logging.WARNING))
        if access == "list":
            assert repository.list_pipelines() == []
        elif access == "versions":
            assert repository.list_versions("daily") == []
        elif access in ("load_latest", "load_pinned"):
            with pytest.raises(KeyError):
                _ = repository.load("daily", ver=1 if access == "load_pinned" else None)
        else:
            assert repository.publish(_job(lambda: add.pod(_source()))).version == 1
        # The first access reports the table; later ones do not report it again.
        assert sum("prdb_v1" in r.getMessage() for r in caplog.records) == 1
        _ = repository.list_pipelines()
    assert sum("prdb_v1" in r.getMessage() for r in caplog.records) == 1
    assert read_paths
    assert old_path not in read_paths


def test_a_refused_version_is_retired_by_a_winner_of_one_identity() -> None:
    """A committed row with the same job hash but another document is not ours."""
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    other = PipelineRepository(store)
    refused = _job(lambda: add.pod(_source(), label="total"))
    with (
        patch.object(store, "add_records", side_effect=ValueError("refused")),
        patch.object(store, "get_record_by_id", side_effect=OSError("readback")),
        pytest.raises(ValueError, match="refused"),
    ):
        _ = repository.publish(refused)
    assert len(repository._refused_versions) == 1  # pyright: ignore[reportPrivateUsage]

    winner = other.publish(_job(lambda: add.pod(_source(), label="sum")))
    assert winner.version == 1
    published = repository.publish(refused)
    assert (published.version, published.job_hash) == (2, winner.job_hash)
    assert published.function_nodes == ("total",)
    assert not repository._refused_versions  # pyright: ignore[reportPrivateUsage]
    assert repository.list_versions("daily") == [winner, published]


def test_a_loaded_job_with_a_slot_it_cannot_rebuild_hashes_as_saved() -> None:
    """An in-memory source is not rebuilt; its saved binding answers for it."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob(name="daily", database=database)
    with job:
        _ = add.pod(_source(), label="total")
    published = repository.publish(job)
    loaded = repository.load(published.name, database=database)
    assert loaded.nodes["measurements"].bound_source is None
    assert repository.publish(loaded) == published


def test_the_recipe_enters_null_for_a_never_bound_slot() -> None:
    """The preimage, spelled out: a slot never bound enters with null content."""

    def build() -> None:
        slot = SourceNode(
            name="measurements",
            tag_schema=Schema({}),
            data_schema=Schema({"x": int, "y": int}),
        )
        _ = add.pod(slot, label="total")

    job = _job(build)
    slot, total = job.nodes["measurements"], job.nodes["total"]
    expected = sorted(
        (
            [None, node.pipeline_hash().to_string(), node.node_hash().to_string()]
            for node in (slot, total)
        ),
        key=json.dumps,
    )
    digest = hashlib.sha256(canonical_json(expected)).hexdigest()
    assert _hash(job) == f"{PIPELINE_IDENTITY_HASH_LABEL}:{digest}"


def test_rebinding_a_rebuildable_slot_of_a_loaded_job_changes_the_hash(
    tmp_path: Path,
) -> None:
    first_csv, second_csv = tmp_path / "first.csv", tmp_path / "second.csv"
    for path in (first_csv, second_csv):
        _ = path.write_text("group,trial,x,y\na,1,1,2\n", encoding="utf-8")

    def csv(path: Path, record_id_columns: tuple[str, ...]) -> CSVSource:
        return CSVSource(
            str(path),
            tag_columns=["group", "trial"],
            tag_only_columns=True,
            source_id="measurements",
            record_id_columns=record_id_columns,
        )

    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob(name="daily", database=database)
    with job:
        _ = add_nullable.pod(csv(first_csv, ()), label="total")
    published = repository.publish(job)
    loaded = repository.load(published.name, database=database)
    assert loaded.nodes["measurements"].bound_source is not None
    assert _hash(loaded) == published.job_hash
    loaded.bind(sources={"measurements": csv(second_csv, ("group", "trial"))})
    assert _hash(loaded) != published.job_hash


class _CustomJoin(Join):
    """A user's operator: Orcapod defines no node hash for it (ITL-1848)."""


def test_a_job_with_a_custom_operator_publishes() -> None:
    """A custom operator has no node hash; publication still succeeds, as on main."""

    def build(left_id: str) -> Callable[[], object]:
        def inner() -> None:
            left, right = _joined_rows(left_id, "x"), _joined_rows("right", "y")
            _ = add.pod(_CustomJoin()(left, right, label="joined"), label="total")

        return inner

    first, again, other = _job(build("left")), _job(build("left")), _job(build("other"))
    with pytest.raises(ValueError, match="custom operator"):
        _ = first.nodes["joined"].node_hash()
    published = PipelineRepository(InMemoryArrowDatabase()).publish(first)
    assert published.job_hash == _hash(again)
    assert published.job_hash != _hash(other)


def test_an_unbound_slot_of_a_loaded_job_hashes_as_never_bound(
    tmp_path: Path,
) -> None:
    """Unbinding drops the saved binding: the nodes it feeds enter null content."""
    path = tmp_path / "measurements.csv"
    _ = path.write_text("group,trial,x,y\na,1,1,2\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob(name="daily", database=database)
    with job:
        source = CSVSource(
            str(path),
            tag_columns=["group", "trial"],
            tag_only_columns=True,
            source_id="measurements",
        )
        _ = add_nullable.pod(source, label="total")
    job.run()
    published = repository.publish(job)
    loaded = repository.load(published.name, database=database)
    loaded.nodes["measurements"].bound_source = None
    # The node keeps its loaded run hash; the job hash must not use it.
    _ = loaded.nodes["total"].content_hash()
    nodes = [loaded.nodes["measurements"], loaded.nodes["total"]]
    expected = sorted(
        (
            [None, node.pipeline_hash().to_string(), node.node_hash().to_string()]
            for node in nodes
        ),
        key=json.dumps,
    )
    digest = hashlib.sha256(canonical_json(expected)).hexdigest()
    assert _hash(loaded) == f"{PIPELINE_IDENTITY_HASH_LABEL}:{digest}"
    assert _hash(loaded) != published.job_hash


def test_a_store_that_cannot_list_its_tables_still_serves_reads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryArrowDatabase()
    published = PipelineRepository(store).publish(
        _job(lambda: add.pod(_source(), label="total"))
    )
    reader = PipelineRepository(store)
    refusal = OrcapodDatabaseReadError("listing denied", ("_pipeline_repository",))
    with (
        patch.object(store, "list_table_paths", side_effect=refusal),
        caplog.at_level(logging.WARNING),
    ):
        assert reader.list_versions("daily") == [published]
        _ = reader.load("daily", ver=1, database=InMemoryArrowDatabase())
    warned = [r for r in caplog.records if "another layout" in r.getMessage()]
    assert len(warned) == 1
    assert "listing denied" in warned[0].getMessage()


class _OtherCustomJoin(Join):
    """A second user's operator with the same inputs and arguments."""


def test_two_custom_operators_are_told_apart_without_a_node_hash() -> None:
    """Only the node hash is missing: content and pipeline hash name the operator."""

    def build(operator: type[Join]) -> Callable[[], object]:
        def inner() -> None:
            left, right = _joined_rows("left", "x"), _joined_rows("right", "y")
            _ = add.pod(operator()(left, right, label="joined"), label="total")

        return inner

    first, second = _job(build(_CustomJoin)), _job(build(_OtherCustomJoin))
    for label in ("joined", "total"):
        for job in (first, second):
            with pytest.raises(ValueError, match="custom operator"):
                _ = job.nodes[label].node_hash()
        assert first.nodes[label].pipeline_hash() != second.nodes[label].pipeline_hash()
    repository = PipelineRepository(InMemoryArrowDatabase())
    published = [repository.publish(job) for job in (first, second)]
    assert published[0].job_hash != published[1].job_hash
    assert [entry.version for entry in published] == [1, 2]


def test_a_store_that_cannot_list_at_all_warns_once_and_serves_reads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryArrowDatabase()
    published = PipelineRepository(store).publish(
        _job(lambda: add.pod(_source(), label="total"))
    )
    reader = PipelineRepository(store)
    refusal = TableListingNotSupportedError("no listing on this store")
    with (
        patch.object(store, "list_table_paths", side_effect=refusal),
        caplog.at_level(logging.WARNING),
    ):
        assert reader.list_versions("daily") == [published]
        _ = reader.load("daily", ver=1, database=InMemoryArrowDatabase())
    warned = [r for r in caplog.records if "another layout" in r.getMessage()]
    assert len(warned) == 1
    assert "no listing on this store" in warned[0].getMessage()
