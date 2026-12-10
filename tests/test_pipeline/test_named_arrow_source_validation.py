"""Named Arrow inputs validate before a projected job can write any rows."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from orcapod import File, PipelineJob, function_pod
from orcapod.contexts import get_default_context
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import ArrowTableSource


@function_pod(output_keys="out")
def _sum_values(left: int, right: int) -> int:
    return left + right


def _build_and_run(
    job: PipelineJob,
    extra: pa.Array[Any] | pa.ChunkedArray[Any],
    *,
    mode: str,
    reverse: bool,
    spy: pytest.MonkeyPatch | None = None,
) -> list[int]:
    table = pa.Table.from_arrays(
        [
            pa.array(["a", "b"]),
            pa.array([1, 2]),
            pa.array([10, 20]),
            pa.array([100, 200]),
            extra,
        ],
        schema=pa.schema(
            [
                pa.field("site", pa.string(), nullable=False),
                *(
                    pa.field(name, pa.int64(), nullable=False)
                    for name in ("visit", "left", "right")
                ),
                pa.field("extra", extra.type, nullable=False),
            ]
        ),
    )
    if reverse:
        table = table.select(["right", "extra", "visit", "left", "site"])
    tags = ["visit", "site"] if reverse else ["site", "visit"]
    tag_only = ["visit"] if reverse else True

    with job:
        if spy is None:
            source = ArrowTableSource(
                table, tag_columns=tags, tag_only_columns=tag_only, source_id="named"
            )
        else:
            hasher = get_default_context().arrow_hasher
            with spy.context() as patch:
                hash_table = MagicMock(wraps=hasher.hash_table)
                patch.setattr(hasher, "hash_table", hash_table)
                source = ArrowTableSource(
                    table,
                    tag_columns=tags,
                    tag_only_columns=tag_only,
                    source_id="named",
                )
                hash_table.assert_not_called()
        _sum_values.pod(
            source.select_data_columns(
                ["right", "left"] if reverse else ["left", "right"]
            ),
            label="result",
        )
    if mode == "async":
        asyncio.run(job.run_async())
    else:
        job.run()
    return sorted(job.result.as_table().column("out").to_pylist())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("reverse", [False, True])
def test_a_named_source_runs_projected_rows_without_a_construction_table_hash(
    mode: str,
    reverse: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="named_input", database=database)
    assert _build_and_run(
        job, pa.array([0, 1]), mode=mode, reverse=reverse, spy=monkeypatch
    ) == [110, 220]
    assert database.list_table_paths()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "bad", ["null", "nested_null", "malformed_file", "missing_file"]
)
def test_a_named_source_refuses_bad_values_at_construction_before_any_write(
    mode: str,
    reverse: bool,
    bad: str,
    tmp_path: Path,
) -> None:
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job = PipelineJob(name="named_input", database=database, result_database=results)
    if bad == "null":
        extra = pa.chunked_array([[0], [None]], pa.int64())
        error, message = ValueError, "cannot hash column 'extra'"
    elif bad == "nested_null":
        extra = pa.array(
            [[0], [None]], pa.list_(pa.field("item", pa.int64(), nullable=False))
        )
        error, message = ValueError, "cannot hash column 'extra'"
    else:
        present = tmp_path / "present.txt"
        present.write_text("present")
        ext = get_default_context().type_converter.python_type_to_arrow_type(File)
        assert isinstance(ext, pa.ExtensionType)
        invalid = (
            "{"
            if bad == "malformed_file"
            else json.dumps({"path": str(tmp_path / "missing.txt")})
        )
        storage = pa.array(
            [json.dumps({"path": str(present)}), invalid], ext.storage_type
        )
        extra = pa.ExtensionArray.from_storage(ext, storage)
        error, message = RuntimeError, "Failed to process column 'extra'"

    with pytest.raises(error, match=message):
        _build_and_run(job, extra, mode=mode, reverse=reverse)
    assert not job.nodes
    assert database.list_table_paths() == []
    assert results.list_table_paths() == []
