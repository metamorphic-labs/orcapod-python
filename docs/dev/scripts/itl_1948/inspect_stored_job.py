"""Compare a live derived source with the database left by its job.

Run with `uv run python docs/dev/scripts/itl_1948/inspect_stored_job.py`.
"""

from __future__ import annotations

from collections.abc import Callable
from tempfile import TemporaryDirectory
from typing import cast

import pyarrow as pa

from orcapod import (
    FunctionPod,
    Path,
    PipelineJob,
    discover_function_results,
    function_pod,
)
from orcapod.core.data_tags import stored_data_tags, without_tag_kind_marks
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.protocols.core_protocols import FunctionPodProtocol, StreamProtocol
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


class InstanceScopedNode(FunctionJobNode):
    """Use the supported per-content storage layout for the probe."""

    def __init__(
        self,
        function_pod: FunctionPodProtocol,
        input_stream: StreamProtocol,
        label: str | None,
    ) -> None:
        super().__init__(
            function_pod, input_stream, label=label, table_scope="content_hash"
        )


class InstanceScopedJob(PipelineJob):
    """Run actual compiled nodes with the per-content path suffix."""

    function_node_class = InstanceScopedNode


def write_job(
    database: ArrowDatabaseProtocol,
    name: str | tuple[str, ...],
    *,
    reverse_tags: bool = False,
    result_database: ArrowDatabaseProtocol | None = None,
    job_class: type[PipelineJob] = PipelineJob,
) -> tuple[str, str, str, tuple[pa.Schema, pa.Schema], pa.Table]:
    """Write two nodes sharing a pipeline table and retain one node's reference."""
    job = job_class(name=name, database=database, result_database=result_database)
    with job:
        for cohort in ("first", "second"):
            summarize.pod(input_source(cohort, reverse_tags=reverse_tags), label=cohort)
    job.run()
    node = cast(FunctionJobNode, job.nodes["first"])
    source = node.stored_source(source_id=None if name else "explicit")
    return (
        node.content_hash().to_string(),
        source.source_id,
        source.pipeline_hash().to_hex(),
        source.arrow_schemas,
        source.as_table(columns={"system_tags": True, "source": True}),
    )


def input_source(cohort: str, *, reverse_tags: bool = False) -> ArrowTableSource:
    """Build the shared synthetic input used for each path case."""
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
    return ArrowTableSource(
        table,
        tag_columns=["run_key", "cohort"] if reverse_tags else ["cohort", "run_key"],
        tag_only_columns=["cohort"],
        source_id=cohort,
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


def show_case(
    title: str,
    database: ArrowDatabaseProtocol,
    names: set[tuple[str, ...] | None],
    *,
    name: str | None = None,
    result_database: ArrowDatabaseProtocol | None = None,
) -> None:
    """Print the listed paths and confirm the names they support."""
    print(f"--- {title} (view {database.base_path!r}) ---")
    for path in database.list_table_paths():
        print("/".join(path))
    entries = discover_function_results(database, result_database=result_database)
    discovered = {entry.pipeline_name for entry in entries}
    assert discovered == names
    if name is not None:
        assert entries
        for entry in entries:
            source = entry.stored_source(pipeline_name=name)
            assert source.as_table().num_rows > 0
            print("opened source:", source.source_id)
    print("discovered names:", sorted(discovered, key=repr))


def demonstrate_names(open_store: Callable[[str], ArrowDatabaseProtocol]) -> None:
    """Exercise job folders, database view prefixes and result store placement."""
    root = open_store("default")
    write_job(root, "daily")
    show_case("default", root, {("daily",)})

    root = open_store("scoped")
    write_job(root.at("shared"), "daily")
    show_case("explicit pipeline prefix", root, {("shared", "daily")})
    show_case(
        "reader scoped to the database supplied to the job",
        root.at("shared"),
        {("daily",)},
    )
    show_case(
        "reader scoped to the job folder",
        root.at("shared", "daily"),
        {None},
    )

    root = open_store("explicit")
    write_job(root, "daily", result_database=root.at("result_pool"))
    show_case("explicit result view in the same store", root, {("daily",)})
    show_case("result view alone", root.at("result_pool"), set())

    root = open_store("separate-pipeline")
    result_store = open_store("separate-result")
    write_job(root, "daily", result_database=result_store)
    show_case("separate stores, pipeline view", root, set())
    show_case("separate stores, result view", result_store, set())
    show_case(
        "separate stores, both views supplied",
        root,
        {("daily",)},
        name="daily",
        result_database=result_store,
    )

    root = open_store("shared-root")
    write_job(root, "daily")
    write_job(root, "weekly")
    show_case("two named jobs sharing the root", root, {("daily",), ("weekly",)})

    root = open_store("empty-name")
    write_job(root, ())
    show_case("job with an empty name", root, {None})
    show_case(
        "job with an empty name and a surrogate",
        root,
        {None},
        name="recovered",
    )

    root = open_store("standalone")
    node = FunctionJobNode(
        FunctionPod(data_function=summarize.pod.data_function),
        input_source("first"),
        pipeline_database=root,
    )
    node.run()
    show_case("standalone root node", root, {None})

    root = open_store("instance")
    write_job(root, "daily", job_class=InstanceScopedJob)
    show_case("content-hash table scope", root, {("daily",)})


def main() -> None:
    """Run the inspection on in-memory and Delta databases."""
    print("=== In memory ===")
    demonstrate(InMemoryArrowDatabase())
    demonstrate_names(lambda _: InMemoryArrowDatabase())
    print("=== Delta ===")
    with TemporaryDirectory() as directory:
        root = Path(directory)
        demonstrate(
            DeltaTableDatabase(root / "schema"), DeltaTableDatabase(root / "schema")
        )
        demonstrate_names(lambda name: DeltaTableDatabase(root / name))
        scoped_root = root / "scoped" / "shared"
        show_case(
            "independent reader rooted at the physical prefix directory",
            DeltaTableDatabase(scoped_root),
            {("daily",)},
        )
        show_case(
            "independent reader rooted at the physical job directory",
            DeltaTableDatabase(scoped_root / "daily"),
            {None},
        )


if __name__ == "__main__":
    main()
