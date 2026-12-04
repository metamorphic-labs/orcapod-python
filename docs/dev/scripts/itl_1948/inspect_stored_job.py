"""Compare a live derived source with the database left by its job.

Run with `uv run python docs/dev/scripts/itl_1948/inspect_stored_job.py`.
"""

from __future__ import annotations

from tempfile import TemporaryDirectory
from typing import cast

import pyarrow as pa

from orcapod import Path, PipelineJob, function_pod
from orcapod.core.data_tags import stored_data_tags, without_tag_kind_marks
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import ArrowTableSource
from orcapod.system_constants import (
    PIPELINE_DB_SCHEMA_VERSION,
    RESULT_DB_SCHEMA_VERSION,
    constants,
)
from orcapod.types import ContentHash


@function_pod(output_keys=["score", "note", "artifact"])
def summarize(run_key: int, value: float) -> tuple[float, str | None, Path]:
    """Return a mix of numeric, nullable large-string, and logical output."""
    return value * 2, "ok" if run_key % 2 else None, Path(f"artifact-{run_key}")


def write_job(
    database: ArrowDatabaseProtocol,
    name: str | tuple[str, ...],
    *,
    reverse_tags: bool = False,
) -> tuple[str, str, str, tuple[pa.Schema, pa.Schema], pa.Table]:
    """Write two nodes sharing a pipeline table and retain one node's reference."""
    job = PipelineJob(name=name, database=database)
    with job:
        for cohort in ("first", "second"):
            table = pa.Table.from_arrays(
                [
                    pa.array([cohort, cohort], type=pa.large_string()),
                    pa.array([1, 2], type=pa.int32()),
                    pa.array([3.5, 4.5], type=pa.float64()),
                ],
                schema=pa.schema(
                    [
                        pa.field("cohort", pa.large_string(), nullable=False),
                        pa.field("run_key", pa.int32(), nullable=False),
                        pa.field("value", pa.float64(), nullable=False),
                    ]
                ),
            )
            tags = ["run_key", "cohort"] if reverse_tags else ["cohort", "run_key"]
            source = ArrowTableSource(
                table,
                tag_columns=tags,
                tag_only_columns=["cohort"],
                source_id=cohort,
            )
            summarize.pod(source, label=cohort)
    job.run()
    node = cast(FunctionJobNode, job.nodes["first"])
    source = node.as_source()
    return (
        node.content_hash().to_string(),
        source.source_id,
        source.pipeline_hash().to_hex(),
        source.arrow_schemas,
        source.as_table(columns={"system_tags": True, "source": True}),
    )


def inspect_database(
    database: ArrowDatabaseProtocol,
) -> tuple[tuple[pa.Schema, pa.Schema], dict[str, list[int]]]:
    """Inspect the stored paths, schemas and result links without a node."""
    paths = database.list_table_paths()
    (pipeline_path,) = (p for p in paths if p[-1] == PIPELINE_DB_SCHEMA_VERSION)
    (result_path,) = (p for p in paths if p[-1] == RESULT_DB_SCHEMA_VERSION)
    pipeline = database.get_all_records(pipeline_path)
    result = database.get_all_records(
        result_path, record_id_column=constants.DATA_RECORD_ID
    )
    assert pipeline is not None and result is not None
    print("pipeline path:", "/".join(pipeline_path))
    print("result path:", "/".join(result_path))
    print("pipeline fields:", pipeline.column_names)
    print("result fields:", result.column_names)
    print("stored data-tags:", stored_data_tags(pipeline.schema))
    print(
        "stored __data_context:",
        pipeline[constants.DATA_CONTEXT_COL].unique().to_pylist(),
    )

    tags = [name for name in pipeline.column_names if not name.startswith("_")]
    from_results = [name for name in result.column_names if not name.startswith("_")]
    data_tags = [name for name in tags if name in stored_data_tags(pipeline.schema)]
    unmarked = without_tag_kind_marks(pipeline).schema
    schemas = (
        pa.schema([unmarked.field(name) for name in tags]),
        pa.schema(
            [unmarked.field(name) for name in data_tags]
            + [result.schema.field(name) for name in from_results]
        ),
    )
    output_ids = set(result[constants.DATA_RECORD_ID].to_pylist())
    by_node: dict[str, list[int]] = {}
    for node_hash, result_id, run_key in zip(
        pipeline[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        pipeline[constants.DATA_RECORD_ID].to_pylist(),
        pipeline["run_key"].to_pylist(),
        strict=True,
    ):
        assert result_id in output_ids
        assert isinstance(node_hash, bytes)
        assert isinstance(run_key, int)
        digest = ContentHash.from_prefixed_digest(node_hash).to_string()
        by_node.setdefault(digest, []).append(run_key)
    print("node groups:", sorted(sorted(keys) for keys in by_node.values()))
    print("pipeline/result row counts:", pipeline.num_rows, result.num_rows)
    return schemas, by_node


def demonstrate(
    database: ArrowDatabaseProtocol,
    read_database: ArrowDatabaseProtocol | None = None,
) -> None:
    """Establish both recoverable fields and ambiguity in the stored identity."""
    reference = write_job(database, ("outer", "inner"))
    if read_database is None:
        read_database = database
    schemas, by_node = inspect_database(read_database)
    node_hash, source_id, pipeline_hash, declared_schemas, table = reference
    assert sorted(by_node[node_hash]) == [1, 2]
    print("reference source id:", source_id)
    print("reference source pipeline hash:", pipeline_hash)
    print("declared tag and data schemas:", *declared_schemas, sep="\n")
    print("stored tag and data schemas:", *schemas, sep="\n")
    print(
        "declared and stored schemas equal (including field metadata):",
        [
            left.equals(right, check_metadata=True)
            for left, right in zip(declared_schemas, schemas, strict=True)
        ],
    )
    print("derived columns:", table.column_names)
    print(
        "derived record ids:",
        sorted(
            record
            for name in table.column_names
            if name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX)
            for record in cast(list[str], table[name].to_pylist())
        ),
    )

    paths_before = read_database.list_table_paths()
    alias_hash, alias_id, alias_pipeline_hash, alias_schemas, _ = write_job(
        database.at("outer"), "inner", reverse_tags=True
    )
    assert paths_before == read_database.list_table_paths()
    assert alias_hash == node_hash
    assert alias_pipeline_hash == pipeline_hash
    assert alias_id != source_id
    assert alias_schemas[0].names == list(reversed(declared_schemas[0].names))
    for path in paths_before:
        table_after = read_database.get_all_records(path)
        assert table_after is not None
        expected_rows = 4 if path[-1] == PIPELINE_DB_SCHEMA_VERSION else 2
        assert table_after.num_rows == expected_rows
    print("same path and node hash, second default source id:", alias_id)
    print("second declared tag order:", alias_schemas[0].names)


def main() -> None:
    """Run the inspection on in-memory and Delta databases."""
    print("=== In memory ===")
    demonstrate(InMemoryArrowDatabase())
    print("=== Delta ===")
    with TemporaryDirectory() as directory:
        demonstrate(DeltaTableDatabase(directory), DeltaTableDatabase(directory))


if __name__ == "__main__":
    main()
