"""End-to-end tests for Pipeline.save() and Pipeline.load()."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

import orcapod
import orcapod.contexts
from orcapod.config import DEFAULT_CONFIG, DisplayConfig, HashingConfig, OrcapodConfig
from orcapod.contexts import create_registry
from orcapod.core.nodes import SourceNode
from orcapod.core.operators import Join, MapColumns
from orcapod.core.sources import ArrowTableSource, CSVSource
from orcapod.databases.in_memory_databases import InMemoryArrowDatabase
from orcapod.errors import FunctionRestorationWarning, InputValidationError
from orcapod.logical_types.canonical_form import (
    EXTENSION_METADATA_KEY,
    storage_form_field,
)
from orcapod.logical_types.identifier import arrow_type_identifier
from orcapod.pipeline import Pipeline
from orcapod.pipeline.job import PipelineJob
from orcapod.pipeline.serialization import (
    PIPELINE_FORMAT_VERSION,
    LoadStatus,
    serialize_arrow_schema,
)
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.types import Schema


@orcapod.function_pod(output_keys="y", function_name="_metric")
def _score(x: int) -> int:
    return x * 2


def _metric(x: int) -> int:
    return x * 3


@orcapod.function_pod(
    output_keys=["y", "z", "labels"],
    input_schema={"x": int, "w": int | None},
    output_schema={"y": int, "z": int | None, "labels": list[Literal["ok"]]},
)
def _explicit_schemas(x, w: float | None) -> tuple[float, float | None, list[str]]:
    return x, w, ["ok"]


@pytest.mark.parametrize("legacy", [False, True])
def test_load_resolves_the_callable_separately_from_its_logical_name(
    tmp_path: Path, legacy: bool
) -> None:
    source = SourceNode(
        name="source", tag_schema=Schema({"id": int}), data_schema=Schema({"x": int})
    )
    with Pipeline(name="scores") as pipeline:
        _ = _score.pod(source, label="score")
    path = tmp_path / "pipeline.json"
    pipeline.save(path)

    if legacy:
        saved = json.loads(path.read_text())
        descriptor = next(n for n in saved["nodes"].values() if n["label"] == "score")
        config = descriptor["function_config"]["data_function"]["config"]
        config.pop("function_name", None)
        config["callable_name"] = _metric.__name__
        _ = path.write_text(json.dumps(saved))
        with pytest.warns(FunctionRestorationWarning, match="read-only"):
            loaded = Pipeline.load(path)
        assert loaded.nodes["score"].load_status is LoadStatus.READ_ONLY
        return

    loaded = Pipeline.load(path)
    csv = tmp_path / "input.csv"
    _ = csv.write_text("id,x\n1,10\n")
    job = PipelineJob.from_pipeline(
        loaded,
        sources={"source": CSVSource(csv, tag_columns=["id"], tag_only_columns=True)},
        database=InMemoryArrowDatabase(),
    )
    _ = job.run()
    assert job.nodes["score"].as_table()["y"].to_pylist() == [20]
    assert (
        job.nodes["score"].producer.data_function.canonical_function_name == "_metric"
    )


def test_load_keeps_explicit_function_schemas(tmp_path: Path) -> None:
    source = SourceNode(
        name="source",
        tag_schema=Schema({"id": int}),
        data_schema=Schema({"x": int, "w": int | None}),
    )
    with Pipeline(name="schemas") as pipeline:
        original = _explicit_schemas.pod(source, label="declared")
    path = tmp_path / "pipeline.json"
    pipeline.save(path)

    node = Pipeline.load(path).nodes["declared"]
    assert node.load_status is LoadStatus.FULL
    assert node.producer.input_data_schema == Schema({"x": int, "w": int | None})
    assert node.output_schema()[1] == Schema(
        {"y": int, "z": int | None, "labels": list[Literal["ok"]]}
    )
    assert node.pipeline_hash() == original.pipeline_hash()


def test_restored_function_needs_its_result_database_to_be_runnable(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "input.csv"
    _ = csv.write_text("id,x\n1,10\n")
    database = InMemoryArrowDatabase()
    result_database = InMemoryArrowDatabase()
    with PipelineJob(
        name="scores", database=database, result_database=result_database
    ) as job:
        _ = _score.pod(
            CSVSource(csv, tag_columns=["id"], tag_only_columns=True), label="score"
        )
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)

    loaded = PipelineJob.load(path, database=database)
    assert loaded.nodes["score"].load_status is LoadStatus.UNAVAILABLE
    assert not loaded.is_runnable("score")
    loaded.bind(result_database=result_database)
    assert loaded.is_runnable("score")


@pytest.fixture
def structural_schema() -> tuple[pa.Schema, pa.ExtensionType, UniversalTypeConverter]:
    """Return a live structural schema and the converter that knows its type."""

    @orcapod.dataclass
    class Payload:
        count: int

    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    extension = converter.register_python_class(Payload)
    assert isinstance(extension, pa.ExtensionType)
    return pa.schema([("payload", extension)]), extension, converter


def test_standalone_schema_save_does_not_register_structural_type(
    structural_schema,
) -> None:
    """A live extension alone does not populate the save context."""
    schema, extension, _ = structural_schema
    converter = create_registry().get_context().type_converter
    assert (
        converter.get_logical_type_by_arrow_extension_name(extension.extension_name)
        is None
    )

    with pytest.raises(
        ValueError, match="The schema cannot be saved: Column 'payload'"
    ):
        serialize_arrow_schema(schema, converter)

    assert (
        converter.get_logical_type_by_arrow_extension_name(extension.extension_name)
        is None
    )


@pytest.mark.parametrize("placement", ["struct", "top_level", "list"])
def test_save_rejects_mismatched_structural_storage(tmp_path, placement: str) -> None:
    """A valid structural identifier cannot replace a column's physical type."""

    @orcapod.dataclass
    class Pair:
        value: int
        offset: int

    writer_converter = create_registry().get_context().type_converter
    assert isinstance(writer_converter, UniversalTypeConverter)
    writer_converter.register_python_class(Pair)
    extension = writer_converter.python_type_to_arrow_type(Pair)
    assert isinstance(extension, pa.ExtensionType) and isinstance(
        extension.storage_type, pa.StructType
    )
    identifier = arrow_type_identifier(extension)
    pair = pa.field(
        "pair",
        pa.struct(
            [
                extension.storage_type.field("value").with_type(pa.string()),
                extension.storage_type.field("offset"),
            ]
        ),
        metadata={
            b"ARROW:extension:name": identifier.name.encode("utf-8"),
            b"ARROW:extension:metadata": identifier.metadata,
        },
    )
    tags = pa.schema([pa.field("site", pa.int64()), pa.field("trial", pa.int64())])
    other = pa.field("count", pa.int64())
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_python_class(Pair)
    if placement == "top_level":
        column = pair
        # The explicit Arrow types of a slot with Python schemas reach the writer
        # directly. An Arrow declaration checks top-level identifiers at construction.
        source = SourceNode(
            "source",
            tag_schema=Schema({"site": int | None, "trial": int | None}),
            data_schema=Schema({"pair": Pair | None, "count": int | None}),
            arrow_schemas=(tags, pa.schema([pair, other])),
            data_context=context,
        )
    else:
        column = (
            pa.field("outer", pa.struct([pair, pa.field("weight", pa.int64())]))
            if placement == "struct"
            else pa.field("pairs", pa.list_(pair))
        )
        source = SourceNode(
            "source", tags, pa.schema([other, column]), data_context=context
        )

    with Pipeline(name="structural_storage") as pipeline:
        MapColumns({"site": "location", "count": "total"})(source)

    path = tmp_path / "pipeline.json"
    with pytest.raises(ValueError, match=f"column {column.name!r}: its Arrow storage"):
        pipeline.save(path)
    assert not path.exists()


@pytest.fixture
def details_storage(monkeypatch):
    """Return a registered structural type's writer context and storage field."""

    @orcapod.dataclass
    class Details:
        text: str
        values: list[int]

    registry = create_registry()
    monkeypatch.setattr(orcapod.contexts, "_registry", registry)
    writer_context = registry.get_context()
    writer_converter = writer_context.type_converter
    assert isinstance(writer_converter, UniversalTypeConverter)
    writer_converter.register_python_class(Details)
    extension = writer_converter.python_type_to_arrow_type(Details)
    assert isinstance(extension, pa.ExtensionType) and isinstance(
        extension.storage_type, pa.StructType
    )
    identifier = arrow_type_identifier(extension)
    details = pa.field(
        "details",
        extension.storage_type,
        metadata={
            b"ARROW:extension:name": identifier.name.encode("utf-8"),
            b"ARROW:extension:metadata": identifier.metadata,
        },
    )
    return writer_context, details


def _change_details_storage(details, converter, difference):
    """Change a field inside the storage described by the Details identifier."""
    if difference == "struct_field_order":
        return details.with_type(pa.struct(list(reversed(list(details.type)))))
    values = details.type.field("values")
    text = details.type.field("text")
    if difference == "nested_logical_identifier":
        path_type = converter.python_type_to_arrow_type(Path)
        assert isinstance(path_type, pa.ExtensionType)
        identifier = arrow_type_identifier(path_type)
        text = text.with_metadata(
            {
                b"ARROW:extension:name": identifier.name.encode("utf-8"),
                b"ARROW:extension:metadata": identifier.metadata,
            }
        )
    elif difference == "list_item_name":
        list_type = values.type
        assert isinstance(list_type, pa.LargeListType)
        values = values.with_type(
            pa.large_list(list_type.value_field.with_name("element"))
        )
    elif difference == "ordinary_metadata":
        text = text.with_metadata({b"description": b"example"})
    return details.with_type(pa.struct([text, values]))


def _pipeline_with_nested_storage(context, field):
    """Build a pipeline with a storage field nested in its source slot."""
    source = SourceNode(
        "source",
        pa.schema([pa.field("site", pa.int64()), pa.field("trial", pa.int64())]),
        pa.schema(
            [pa.field("count", pa.int64()), pa.field("outer", pa.struct([field]))]
        ),
        data_context=context,
    )
    with Pipeline(name="structural_storage") as pipeline:
        MapColumns({"site": "location", "count": "total"})(source)
    return pipeline


@pytest.mark.parametrize("difference", ["nested_logical_identifier", "list_item_name"])
def test_save_rejects_unregistered_structural_storage(
    tmp_path, details_storage, difference: str
) -> None:
    """A source slot cannot save storage hidden by an unregistered identifier."""
    writer_context, details = details_storage
    details = _change_details_storage(
        details, writer_context.type_converter, difference
    )
    pipeline = _pipeline_with_nested_storage(create_registry().get_context(), details)
    path = tmp_path / "pipeline.json"
    with pytest.raises(ValueError, match="column 'outer'.*Unregistered extension type"):
        pipeline.save(path)
    assert not path.exists()


def test_save_rejects_registered_structural_storage_with_nested_identifier(
    tmp_path, details_storage
) -> None:
    """Saving must preserve logical annotations hidden by a registered identifier."""
    writer_context, details = details_storage
    details = _change_details_storage(
        details, writer_context.type_converter, "nested_logical_identifier"
    )
    pipeline = _pipeline_with_nested_storage(writer_context, details)
    path = tmp_path / "pipeline.json"
    with pytest.raises(ValueError, match="column 'outer': its Arrow storage"):
        pipeline.save(path)
    assert not path.exists()


@pytest.mark.parametrize(
    "difference", ["list_item_name", "ordinary_metadata", "struct_field_order"]
)
def test_save_preserves_registered_structural_storage_hash(
    tmp_path, details_storage, difference: str
) -> None:
    """Unchanged storage and hash-neutral differences save to the same bytes."""
    writer_context, details = details_storage
    changed = _change_details_storage(
        details, writer_context.type_converter, difference
    )
    assert writer_context.arrow_hasher.hash_schema(pa.schema([details])) == (
        writer_context.arrow_hasher.hash_schema(pa.schema([changed]))
    )

    original = tmp_path / "original.json"
    modified = tmp_path / "modified.json"
    _pipeline_with_nested_storage(writer_context, details).save(original)
    _pipeline_with_nested_storage(writer_context, changed).save(modified)
    assert modified.read_bytes() == original.read_bytes()


@pytest.mark.parametrize("nested", [False, True], ids=["column", "struct_child"])
def test_save_rejects_extension_metadata_without_name(tmp_path, nested: bool) -> None:
    """An incomplete extension annotation would be lost on load."""
    context = create_registry().get_context()
    path_type = context.type_converter.python_type_to_arrow_type(Path)
    logical = storage_form_field(pa.field("path", path_type))
    assert logical.metadata is not None
    orphan = pa.field(
        "outer",
        pa.large_string(),
        metadata={EXTENSION_METADATA_KEY: logical.metadata[EXTENSION_METADATA_KEY]},
    )
    column = (
        pa.field("outer", pa.struct([orphan.with_name("text")])) if nested else orphan
    )
    source = SourceNode(
        "source",
        pa.schema([("site", pa.int64())]),
        pa.schema([pa.field("count", pa.int64()), column, logical]),
        data_context=context,
    )
    with Pipeline(name="incomplete_extension_annotation") as pipeline:
        MapColumns({"site": "location", "count": "total"})(source)

    path = tmp_path / "pipeline.json"
    with pytest.raises(ValueError, match="column 'outer':.*extension annotations"):
        pipeline.save(path)
    assert not path.exists()


@pytest.mark.parametrize("placement", ["column", "struct_child", "schema"])
@pytest.mark.parametrize("with_logical", [False, True], ids=["plain", "logical"])
def test_save_extra_extension_metadata(
    tmp_path: Path, placement: str, with_logical: bool
) -> None:
    """Saving may drop a reserved marker only when the schema hash ignores it."""
    context = create_registry().get_context()
    marker: dict[bytes | str, bytes | str] = {b"ARROW:extension:review-marker": b"keep"}
    siblings: list[pa.Field[pa.DataType]] = [pa.field("count", pa.int64())]
    if with_logical:
        path_type = context.type_converter.python_type_to_arrow_type(Path)
        siblings.append(pa.field("path", path_type))
    raw = pa.field("raw", pa.large_string())
    control = raw
    if placement == "column":
        raw = raw.with_metadata(marker)
    elif placement == "struct_child":
        child = raw.with_name("text")
        control = pa.field("raw", pa.struct([child]))
        raw = pa.field("raw", pa.struct([child.with_metadata(marker)]))
    data = pa.schema(
        [raw, *siblings], metadata=marker if placement == "schema" else None
    )
    control_schema = pa.schema([control, *siblings])
    hash_schema = context.arrow_hasher.hash_schema
    assert (hash_schema(data) != hash_schema(control_schema)) == with_logical

    def build_pipeline(schema: pa.Schema) -> Pipeline:
        source = SourceNode(
            "source", pa.schema([("site", pa.int64())]), schema, data_context=context
        )
        with Pipeline(name="extension_metadata") as pipeline:
            _ = MapColumns({"site": "location", "count": "total"})(source)
        return pipeline

    path = tmp_path / "pipeline.json"
    pipeline = build_pipeline(data)
    if with_logical:
        location = "schema metadata" if placement == "schema" else "column 'raw'"
        with pytest.raises(ValueError, match=rf"{location}:.*extension annotations"):
            pipeline.save(path)
        assert not path.exists()
    else:
        control_path = tmp_path / "control.json"
        build_pipeline(control_schema).save(control_path)
        pipeline.save(path)
        assert path.read_bytes() == control_path.read_bytes()
        loaded_source = next(iter(Pipeline.load(path).source_pods.values()))
        assert hash_schema(loaded_source.arrow_schemas[1]) == hash_schema(data)


@orcapod.dataclass
class _StorageLeaf:
    """A leaf with two fields whose storage order can change."""

    label: str
    number: int


@orcapod.dataclass
class _StorageBranch:
    """A branch with leaves nested two list levels deep."""

    leaves: list[list[_StorageLeaf]]
    count: int


def test_save_rejects_extra_extension_metadata_in_reordered_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Matching reordered storage by name must still check deeply nested metadata."""

    registry = create_registry()
    monkeypatch.setattr(orcapod.contexts, "_registry", registry)
    context = registry.get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_python_class(_StorageLeaf)
    converter.register_python_class(_StorageBranch)
    branch = storage_form_field(
        pa.field("branch", converter.python_type_to_arrow_type(_StorageBranch))
    )
    assert isinstance(branch.type, pa.StructType)
    leaves = branch.type.field("leaves")
    assert isinstance(leaves.type, pa.LargeListType)
    inner = leaves.type.value_field
    assert isinstance(inner.type, pa.LargeListType)
    leaf = inner.type.value_field
    assert isinstance(leaf.type, pa.StructType)
    label = leaf.type.field("label").with_metadata(
        {b"ARROW:extension:review-marker": b"keep"}
    )
    leaf = leaf.with_type(pa.struct([leaf.type.field("number"), label]))
    leaves = leaves.with_type(pa.large_list(inner.with_type(pa.large_list(leaf))))
    branch = branch.with_type(pa.struct([branch.type.field("count"), leaves]))
    pipeline = _pipeline_with_nested_storage(context, branch)

    path = tmp_path / "pipeline.json"
    with pytest.raises(ValueError, match="column 'outer':.*extension annotations"):
        pipeline.save(path)
    assert not path.exists()


@pytest.fixture
def spec_pipeline(tmp_path):
    """A compiled Pipeline using SourceNode leaves."""

    def _src(tag, data):
        tbl = pa.table(
            {
                tag: pa.array(["a"], type=pa.large_string()),
                data: pa.array([1], type=pa.int64()),
            }
        )
        return ArrowTableSource(
            tbl, tag_columns=[tag], tag_only_columns=True, infer_nullable=True
        )

    src_a = _src("key", "value")
    src_b = _src("key", "score")
    tag_a, data_a = src_a.output_schema()
    tag_b, data_b = src_b.output_schema()

    node_a = SourceNode(name="source_a", tag_schema=tag_a, data_schema=data_a)
    node_b = SourceNode(name="source_b", tag_schema=tag_b, data_schema=data_b)

    pipeline = Pipeline(name="spec_pipe")
    with pipeline:
        Join()(node_a, node_b, label="joiner")

    return pipeline, tmp_path


@pytest.fixture(params=[False, True], ids=["forward", "reverse"])
def hashing_settings_pipeline(request):
    """Build the same join with two tag, data and operand arrangements."""

    def build(left_config: OrcapodConfig = DEFAULT_CONFIG) -> Pipeline:
        def schema(*names: str) -> Schema:
            order = names[::-1] if request.param else names
            return Schema({name: int for name in order})

        left = SourceNode(
            name="left",
            tag_schema=schema("k1", "k2", "k3"),
            data_schema=schema("a", "b", "c"),
            config=left_config,
        )
        right = SourceNode(
            name="right",
            tag_schema=schema("k1", "k2", "k3"),
            data_schema=schema("d", "e", "f"),
        )
        inputs = (right, left) if request.param else (left, right)
        with Pipeline(name="hashing_settings") as pipeline:
            Join()(*inputs, label="joiner")
        return pipeline

    return build


def test_load_refuses_reserved_user_columns_in_saved_schema(spec_pipeline) -> None:
    pipeline, tmp_path = spec_pipeline
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    joiner = next(node for node in saved["nodes"].values() if node["label"] == "joiner")
    schema = joiner["output_schema"]
    schema["data"]["_score"] = schema["data"].pop("score")
    schema["tag"]["_key"] = schema["tag"].pop("key")
    path.write_text(json.dumps(saved))

    with pytest.raises(
        InputValidationError, match="'_key'.*'_score'.*reserved for Orcapod"
    ):
        Pipeline.load(path)


def test_load_refuses_reserved_targets_in_saved_operator_config(tmp_path) -> None:
    source = SourceNode(
        name="origin",
        tag_schema=Schema({"key": int}),
        data_schema=Schema({"value": int}),
    )
    pipeline = Pipeline(name="rename")
    with pipeline:
        MapColumns({"key": "id", "value": "result"})(source, label="renamed")
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    rename = next(
        node for node in saved["nodes"].values() if node["label"] == "renamed"
    )
    rename["operator_config"]["config"]["name_map"] = {"key": "_id", "value": "_result"}
    path.write_text(json.dumps(saved))

    with pytest.raises(
        InputValidationError, match="'_id'.*'_result'.*reserved for Orcapod"
    ):
        Pipeline.load(path)


def test_saved_pipeline_accepts_old_default_hashing_settings(
    hashing_settings_pipeline, tmp_path
) -> None:
    pipeline = hashing_settings_pipeline()
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    operator = next(n for n in saved["nodes"].values() if n["node_type"] == "operator")
    # A read-only node restores its display settings directly from the descriptor.
    del operator["operator_config"]
    # The old writer serialized all dataclass defaults alongside a display override.
    operator["config"] = dataclasses.asdict(
        DEFAULT_CONFIG.with_updates(display=DisplayConfig(max_rows=17))
    )
    operator["config"]["hashing"] = {
        "system_tag_n_char": None,
        "schema_n_char": None,
        "path_n_char": None,
    }
    path.write_text(json.dumps(saved))

    loaded = Pipeline.load(path)
    assert loaded.nodes["joiner"].orcapod_config.display.max_rows == 17
    loaded.save(path)
    resaved = json.loads(path.read_text())
    operator = next(
        n for n in resaved["nodes"].values() if n["node_type"] == "operator"
    )
    assert operator["config"]["hashing"] == {}


def test_pipeline_save_omits_removed_hashing_settings(
    hashing_settings_pipeline, tmp_path
) -> None:
    @dataclasses.dataclass(frozen=True)
    class LegacyHashingConfig(HashingConfig):
        system_tag_n_char: int = 6
        schema_n_char: int = 0
        path_n_char: int | None = None

    config = OrcapodConfig(display=DisplayConfig(max_rows=17))
    # Simulate a legacy typed object reaching save without constructor validation.
    object.__setattr__(config, "hashing", LegacyHashingConfig())
    pipeline = hashing_settings_pipeline(config)

    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    descriptor = next(n for n in saved["nodes"].values() if n["label"] == "left")
    assert descriptor["config"]["hashing"] == {}
    assert descriptor["config"]["display"]["max_rows"] == 17
    assert "left" in Pipeline.load(path).nodes


@pytest.mark.parametrize("node_type", ["source", "operator"])
@pytest.mark.parametrize("key", ["system_tag_n_char", "schema_n_char", "path_n_char"])
@pytest.mark.parametrize("as_array", [False, True], ids=["object", "array"])
def test_saved_pipeline_refuses_removed_hashing_settings(
    hashing_settings_pipeline, tmp_path, node_type: str, key: str, as_array: bool
) -> None:
    pipeline = hashing_settings_pipeline()
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    node = next(n for n in saved["nodes"].values() if n["node_type"] == node_type)
    fields = {key: 6}
    node["config"] = {"hashing": [{}, fields] if as_array else fields}
    path.write_text(json.dumps(saved))

    with pytest.raises(ValueError, match=rf"hashing\.{key}"):
        Pipeline.load(path)


class TestPipelineBlueprintSave:
    def test_save_creates_file(self, spec_pipeline):
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        assert path.exists()

    def test_save_has_pipeline_version(self, spec_pipeline):
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        assert data["orcapod_pipeline_version"] == PIPELINE_FORMAT_VERSION

    def test_save_stamps_orcapod_version(self, spec_pipeline):
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        assert data["orcapod_version"] == orcapod.__version__
        assert data["orcapod_pipeline_version"] == "0.4.0"

    def test_load_ignores_orcapod_version(self, spec_pipeline):
        """The stamp is informational: absent or unfamiliar, the file loads."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        for variant in ("absent", "0.0.1", "99.0.0"):
            edited = dict(data)
            if variant == "absent":
                del edited["orcapod_version"]
            else:
                edited["orcapod_version"] = variant
            other = tmp_path / f"pipeline_{variant}.json"
            other.write_text(json.dumps(edited))
            loaded = Pipeline.load(str(other))
            assert set(loaded.nodes) == set(pipeline.nodes)

    def test_save_no_databases_block(self, spec_pipeline):
        """Pure blueprint save must not contain a 'databases' block."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        assert "databases" not in data

    def test_save_source_spec_nodes(self, spec_pipeline):
        """SourceNode nodes must serialize with source_type='node'."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        source_nodes = [
            n
            for n in data["nodes"].values()
            if n.get("node_type") == "source"
            and n.get("source_config", {}).get("source_type") == "node"
        ]
        assert len(source_nodes) == 2

    def test_save_load_roundtrip_preserves_topology(self, spec_pipeline):
        """load() reconstructs the same number of nodes and edges."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        assert len(loaded._persistent_node_map) == len(pipeline._persistent_node_map)
        assert len(list(loaded.dag.edges())) == len(list(pipeline.dag.edges()))

    def test_save_load_restores_spec_names(self, spec_pipeline):
        """SourceNode names must survive save/load."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        node_names = {
            node.name
            for node in loaded._persistent_node_map.values()
            if isinstance(node, SourceNode)
        }
        assert node_names == {"source_a", "source_b"}


class TestPipelineBlueprintLoad:
    def test_load_creates_compiled_pipeline(self, spec_pipeline):
        """Pipeline.load() returns a compiled Pipeline instance."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        assert loaded._compiled is True

    def test_load_restores_pipeline_name(self, spec_pipeline):
        """Pipeline name tuple is preserved across save/load."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        assert loaded.name == ("spec_pipe",)

    def test_load_restores_node_labels(self, spec_pipeline):
        """Labeled nodes are accessible by label after load."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        assert "joiner" in loaded.nodes

    def test_load_version_mismatch_raises(self, spec_pipeline, tmp_path):
        """Loading a file with an unsupported version raises ValueError."""
        pipeline, _ = spec_pipeline
        path = tmp_path / "pipeline_bad.json"
        pipeline.save(str(path))
        data = json.loads(path.read_text())
        data["orcapod_pipeline_version"] = "99.0.0"
        path.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="version"):
            Pipeline.load(str(path))

    def test_load_bindable_and_runnable(self, spec_pipeline):
        """Loaded pipeline can be used to create a runnable PipelineJob and run."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))

        # Build concrete sources matching the SourceSpec schemas declared in spec_pipeline
        src_a = ArrowTableSource(
            pa.table(
                {
                    "key": pa.array(["a", "b"], type=pa.large_string()),
                    "value": pa.array([1, 2], type=pa.int64()),
                }
            ),
            tag_columns=["key"],
            tag_only_columns=True,
            infer_nullable=True,
        )
        src_b = ArrowTableSource(
            pa.table(
                {
                    "key": pa.array(["a", "b"], type=pa.large_string()),
                    "score": pa.array([10, 20], type=pa.int64()),
                }
            ),
            tag_columns=["key"],
            tag_only_columns=True,
            infer_nullable=True,
        )
        store = InMemoryArrowDatabase()
        job = PipelineJob.from_pipeline(
            loaded, sources={"source_a": src_a, "source_b": src_b}, database=store
        )
        _ = job.run()
        assert job._has_run is True
        # Verify all source specs were resolved (no unresolved specs)
        assert job.unbound_sources == []
        # Verify the join node is present in the compiled pipeline
        joiner_node = job.pipeline.nodes.get("joiner")
        assert joiner_node is not None

    def test_load_hash_graph_has_node_types(self, spec_pipeline):
        """_hash_graph on a loaded pipeline has node_type attributes set."""
        pipeline, tmp_path = spec_pipeline
        path = tmp_path / "pipeline.json"
        pipeline.save(str(path))
        loaded = Pipeline.load(str(path))
        for node_hash in loaded._hash_graph.nodes:
            attrs = loaded._hash_graph.nodes[node_hash]
            assert "node_type" in attrs, (
                f"Node {node_hash} missing node_type in _hash_graph"
            )


@pytest.fixture
def compiled_pipeline():
    """A compiled Pipeline using SourceNode leaves (no tmp_path coupling)."""

    def _src(tag, data):
        tbl = pa.table(
            {
                tag: pa.array(["a"], type=pa.large_string()),
                data: pa.array([1], type=pa.int64()),
            }
        )
        return ArrowTableSource(
            tbl, tag_columns=[tag], tag_only_columns=True, infer_nullable=True
        )

    from orcapod.core.operators import Join

    src_a = _src("key", "value")
    src_b = _src("key", "score")
    tag_a, data_a = src_a.output_schema()
    tag_b, data_b = src_b.output_schema()

    node_a = SourceNode(name="source_a", tag_schema=tag_a, data_schema=data_a)
    node_b = SourceNode(name="source_b", tag_schema=tag_b, data_schema=data_b)

    pipeline = Pipeline(name="test_pipe")
    with pipeline:
        Join()(node_a, node_b, label="joiner")

    return pipeline


class TestNewSerializationFormat:
    """Serialization format tests (format 0.4.0, the only one a load reads)."""

    def test_save_load_roundtrip_with_source_node(self, tmp_path, compiled_pipeline):
        """Pipeline.save/load round-trip preserves SourceNode slots."""
        save_path = tmp_path / "test_pipeline.json"
        compiled_pipeline.save(save_path)

        loaded = Pipeline.load(save_path)
        assert loaded._compiled

        for node in loaded._persistent_node_map.values():
            if node.node_type == "source":
                assert isinstance(node, SourceNode), (
                    f"Expected SourceNode after load, got {type(node).__name__}"
                )

    def test_saved_format_has_source_node_type(self, tmp_path, compiled_pipeline):
        """Saved format uses source_type='node'."""
        save_path = tmp_path / "test_pipeline.json"
        compiled_pipeline.save(save_path)

        with open(save_path) as f:
            data = json.load(f)

        for node_data in data.get("nodes", {}).values():
            if node_data.get("node_type") == "source":
                assert (
                    node_data.get("source_config", {}).get("source_type") == "node"
                ), f"Expected source_type='node', got {node_data.get('source_config')}"

    def test_format_version_is_0_4_0(self, tmp_path, compiled_pipeline):
        """Saved format version is 0.4.0."""
        save_path = tmp_path / "test_pipeline.json"
        compiled_pipeline.save(save_path)

        with open(save_path) as f:
            data = json.load(f)

        assert data.get("orcapod_pipeline_version") == "0.4.0", (
            f"Expected version '0.4.0', got {data.get('orcapod_pipeline_version')!r}"
        )

    @pytest.mark.parametrize("version", ["0.1.0", "0.2.0", "0.3.0", "9.9.9", ""])
    def test_an_earlier_or_unknown_version_is_refused(
        self, tmp_path, compiled_pipeline, version
    ):
        """Only format 0.4.0 is read: an earlier file is refused, never migrated."""
        save_path = tmp_path / "pipeline.json"
        compiled_pipeline.save(save_path)

        with open(save_path) as f:
            data = json.load(f)

        data["orcapod_pipeline_version"] = version
        old_path = tmp_path / "old_format.json"
        with open(old_path, "w") as f:
            json.dump(data, f)

        with pytest.raises(ValueError) as caught:
            Pipeline.load(old_path)
        message = str(caught.value)
        assert f"the file was saved with format {version!r}" in message
        assert "this Orcapod reads only format 0.4.0" in message
        assert "Save the pipeline again" in message
        assert str(old_path) in "".join(caught.value.__notes__)
