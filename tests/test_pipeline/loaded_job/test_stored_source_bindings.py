"""Saved derived bindings reconnect to another job's stored rows across processes."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import cast
from unittest.mock import patch

import pytest

from orcapod import PipelineJob, PipelineRepository, SourceNode, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import CSVSource, DerivedSource, DictSource
from orcapod.types import CacheMode


@function_pod(output_keys="doubled")
def double(value: int) -> int:
    """Double the input."""
    return value * 2


@function_pod(output_keys="tripled")
def triple(value: int) -> int:
    """Triple the input."""
    return value * 3


@function_pod(output_keys="left_result")
def left(doubled: int) -> int:
    """Process the left slot's data."""
    return doubled + 1


@function_pod(output_keys="right_result")
def right(tripled: int) -> int:
    """Process the right slot's data."""
    return tripled + 10


def _write_upstream(root: Path, reverse: bool, *, add_row: bool = False) -> None:
    path = root / "input.csv"
    path.write_text("id,value\n1,2\n2,4\n" + ("3,8\n" if add_row else ""))
    source = CSVSource(path, source_id="measurements", tag_columns=["id"])
    job = PipelineJob(
        name=("measurements", "upstream"),
        database=DeltaTableDatabase(root / "upstream").at("experiments"),
        result_database=DeltaTableDatabase(root / "results").at("shared")
        if reverse
        else None,
    )
    with job:
        _ = double.pod(source, label="double")
        _ = triple.pod(source, label="triple")
    job.run()
    job.save(root / "upstream.json")


def _build_downstream(
    root: Path, sources: dict[str, StreamProtocol], reverse: bool
) -> PipelineJob:
    job = PipelineJob(name="downstream", database=DeltaTableDatabase(root / "local"))
    calls = [(left, "left_slot", "left"), (right, "right_slot", "right")]
    with job:
        for function, slot, label in reversed(calls) if reverse else calls:
            tags, data = sources[slot].output_schema()
            _ = function.pod(
                SourceNode(name=slot, tag_schema=tags, data_schema=data), label=label
            )
    job.bind(sources=sources)
    return job


def _node_hashes(job: PipelineJob) -> dict[str, list[str]]:
    return {
        name: [
            node.node_hash().to_string(),
            node.pipeline_hash().to_string(),
            node.content_hash().to_string(),
        ]
        for name, node in job.nodes.items()
    }


def _source_hashes(job: PipelineJob) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for name, source in job.sources.items():
        assert isinstance(source, DerivedSource)
        result[name] = [
            source.source_id,
            source.pipeline_hash().to_string(),
            source.content_hash().to_string(),
        ]
    return result


def _values(stream: StreamProtocol, column: str) -> list[int]:
    return cast("list[int]", stream.as_table().sort_by("id")[column].to_pylist())


def _write_downstream(root: Path, reverse: bool) -> None:
    upstream = PipelineJob.load(root / "upstream.json")
    sources = {
        "left_slot": upstream.double.as_source(),
        "right_slot": upstream.triple.as_source(),
    }
    if reverse:
        sources = dict(reversed(tuple(sources.items())))
    job = _build_downstream(root, sources, reverse)
    job.run()
    (root / "hashes.json").write_text(
        json.dumps({"nodes": _node_hashes(job), "sources": _source_hashes(job)})
    )
    job.save(root / "downstream.json")
    _ = PipelineRepository(DeltaTableDatabase(root / "repository")).publish(job)


def _read_downstream(root: Path, reverse: bool) -> None:
    hashes = json.loads((root / "hashes.json").read_text())
    repository = PipelineRepository(
        DeltaTableDatabase(root / "repository", create_base_path=False)
    )
    file_job = PipelineJob.load(root / "downstream.json")
    for job in (file_job, repository.load("downstream")):
        assert not job.unbound_sources
        assert _source_hashes(job) == hashes["sources"]
        assert _node_hashes(job) == hashes["nodes"]
        assert _values(job.sources["left_slot"], "doubled") == [4, 8, 16]
        assert _values(job.sources["right_slot"], "tripled") == [6, 12, 24]
        _ = job.run(load_only=True)
        assert _values(job.left, "left_result") == [5, 9]
        assert _values(job.right, "right_result") == [16, 22]
    # Use the restored bindings to run a fresh job with executable function pods.
    fresh = _build_downstream(root, file_job.sources, reverse)
    _ = fresh.run()
    assert _values(fresh.left, "left_result") == [5, 9, 17]
    assert _values(fresh.right, "right_result") == [16, 22, 34]


def _process(root: Path, stage: str, reverse: bool = False) -> None:
    _ = subprocess.run(
        [sys.executable, __file__, str(root), stage, str(int(reverse))],
        check=True,
        timeout=60,
    )


@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_reconnect_two_derived_bindings_in_fresh_processes(
    tmp_path: Path, reverse: bool
) -> None:
    """Both loaders recover equal bindings and see rows written after the save."""
    _process(tmp_path, "upstream", reverse)
    _process(tmp_path, "downstream", reverse)
    _process(tmp_path, "additional_rows", reverse)
    (tmp_path / "upstream.json").unlink()
    (tmp_path / "input.csv").unlink()
    if reverse:
        path = tmp_path / "downstream.json"
        saved = json.loads(path.read_text())
        bindings = saved["bindings"]
        bindings["sources"] = dict(reversed(tuple(bindings["sources"].items())))
        path.write_text(json.dumps(saved))
    _process(tmp_path, "reader", reverse)


@pytest.mark.parametrize("missing", ["database", "tables", "locator"])
def test_unavailable_derived_bindings_stay_unbound(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, missing: str
) -> None:
    """Unavailable storage or a legacy config leaves the saved slots unbound."""
    _process(tmp_path, "upstream")
    _process(tmp_path, "downstream")
    path = tmp_path / "downstream.json"
    if missing == "database":
        shutil.move(tmp_path / "upstream", tmp_path / "moved")
    elif missing == "tables":
        shutil.move(tmp_path / "upstream" / "experiments", tmp_path / "moved")
    else:
        saved = json.loads(path.read_text())
        for config in saved["bindings"]["sources"].values():
            del config["stored_node"]
        path.write_text(json.dumps(saved))
    job = PipelineJob.load(path)
    assert sorted(job.unbound_sources) == ["left_slot", "right_slot"]
    if missing != "locator":
        reason = (
            "could not open the upstream database"
            if missing == "database"
            else "table is missing"
        )
        for slot in job.unbound_sources:
            assert f"Could not reconstruct source {slot!r} (derived)" in caplog.text
        assert reason in caplog.text
    if missing == "database":
        assert not (tmp_path / "upstream").exists()


def test_cached_operator_source_reconnects_and_checks_storage(tmp_path: Path) -> None:
    """A tagged copy from a cached operator keeps its identity and sees new rows."""

    def produce(*values: int) -> DerivedSource:
        database = DeltaTableDatabase(tmp_path / "cached")
        upstream = PipelineJob(name="cached", database=database)
        source = DictSource(
            [{"id": index, "doubled": value} for index, value in enumerate(values)],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="inputs",
        )
        with upstream:
            _ = source.select_data_columns("doubled", label="selected")
        node = upstream.selected
        node.attach_databases(database.at(*upstream.name), cache_mode=CacheMode.LOG)
        upstream.run()
        return node.as_source(tags_as_data={"id": "copied"}, source_id="selected")

    source = produce(4, 8)
    saved = tmp_path / "operator.json"
    downstream = PipelineJob(name="consumer")
    with downstream:
        _ = left.pod(source)
    downstream.save(saved)
    with patch(
        "orcapod.core.sources.derived_source.warn_provisional_tags_as_data"
    ) as warn:
        loaded = PipelineJob.load(saved)
    warn.assert_called_once_with("node.as_source()")
    (restored,) = loaded.sources.values()
    assert isinstance(restored, DerivedSource)
    assert restored.source_id == source.source_id
    assert restored.content_hash() == source.content_hash()
    assert restored.pipeline_hash() == source.pipeline_hash()
    assert _values(restored, "copied") == [0, 1]
    updated = produce(4, 10, 16)
    assert updated.content_hash() == source.content_hash()
    assert restored.check_for_new_data()
    assert _values(restored, "doubled") == [4, 10, 16]
    assert restored.as_table().sort_by("id").equals(updated.as_table().sort_by("id"))
    assert not restored.check_for_new_data()
    resaved = tmp_path / "resaved.json"
    loaded.save(resaved)
    original = json.loads(saved.read_text())["bindings"]["sources"]
    assert json.loads(resaved.read_text())["bindings"]["sources"] == original


@pytest.mark.parametrize(
    "uri", ["s3://user:example@bucket/path", "https://example.invalid/path?sig=example"]
)
def test_resaving_a_stored_source_omits_credential_bearing_uri(uri: str) -> None:
    """A retained locator with embedded credentials is omitted on save."""
    config = {"stored_node": {"database": {"type": "delta_table", "root_uri": uri}}}
    assert "stored_node" not in DerivedSource.config_for_resave(config)
    assert config["stored_node"]["database"]["root_uri"] == uri


if __name__ == "__main__":
    root = Path(sys.argv[1])
    reverse = bool(int(sys.argv[3]))
    if sys.argv[2] == "reader":
        _read_downstream(root, reverse)
    elif sys.argv[2] == "downstream":
        _write_downstream(root, reverse)
    else:
        _write_upstream(root, reverse, add_row=sys.argv[2] == "additional_rows")
