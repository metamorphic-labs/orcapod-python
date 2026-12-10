"""A publication's job hash is the identity of its leaf nodes (ITL-2168)."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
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
from orcapod.pipeline.repository import (
    PIPELINE_DOCUMENT_HASH_LABEL,
    PIPELINE_IDENTITY_HASH_LABEL,
)
from orcapod.sources import ArrowTableSource, DictSource
from orcapod.types import ContentHash, Schema


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y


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
    assert PIPELINE_IDENTITY_HASH_LABEL == "pipeline_identity_v1"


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


@pytest.mark.parametrize("order", [("add", "subtract"), ("subtract", "add")])
def test_several_leaves_in_any_order_give_one_hash(order: tuple[str, str]) -> None:
    pods = {"add": add, "subtract": subtract}

    def build_in(sequence: tuple[str, ...]) -> Callable[[], object]:
        def build() -> None:
            source = _source()
            for key in sequence:
                _ = pods[key].pod(source, label=key)

        return build

    reference = _job(build_in(("add", "subtract")))
    ordered = _job(build_in(order))
    upstream = {u for u, _ in ordered._graph_edges}
    leaves = [h for h in ordered._persistent_node_map if h not in upstream]
    assert len(leaves) == 2
    assert _hash(ordered) == _hash(reference)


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


def test_an_unread_bound_source_is_a_leaf() -> None:
    def with_unread() -> None:
        _ = add.pod(_source(), label="total")
        _ = _source("unused").map_data(x="z", label="ignored")

    plain = _job(lambda: add.pod(_source(), label="total"))
    assert _hash(plain) != _hash(_job(with_unread))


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


def test_the_document_hash_ignores_versions_run_fields_and_edge_order() -> None:
    """The comparable document leaves out exactly the advisory fields."""
    job = _job(lambda: add.pod(_source(), label="total"))
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    first = repository.publish(job)
    document = json.loads(job._saved_text())  # pyright: ignore[reportPrivateUsage]
    document["orcapod_version"] = "0.0.0"
    document["pipeline"]["orcapod_version"] = "0.0.0"
    document["pipeline"]["edges"] = list(reversed(document["pipeline"]["edges"]))
    document["run"].update(
        run_id="another", status="pending", unbound_sources=[], expected_rows={}
    )
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        assert repository.publish(job) == first
    document["run"]["node_job_content_hashes"] = {}
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        second = repository.publish(job)
    assert (second.version, second.job_hash) == (2, first.job_hash)


def test_a_repository_table_of_the_earlier_layout_is_reported_not_read(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryArrowDatabase()
    old = pa.table({"__record_id": [b"old"], "pipeline_name": ['["daily"]']})
    store.add_records(("_pipeline_repository", "prdb_v1"), old, "__record_id")
    store.flush()
    repository = PipelineRepository(store)
    with caplog.at_level(logging.WARNING):
        assert repository.list_pipelines() == []
        assert repository.list_versions("daily") == []
    reports = [r for r in caplog.records if "prdb_v1" in r.getMessage()]
    assert len(reports) == 1
    assert repository.publish(_job(lambda: add.pod(_source()))).version == 1
