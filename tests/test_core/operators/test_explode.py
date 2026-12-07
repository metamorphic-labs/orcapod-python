"""List expansion with typed values, parallel tokens and independent row identities."""

import asyncio
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from tests.test_core.operators.several_items import (
    PARALLEL_LISTS,
    async_rows,
    make_source,
    ordered_rows_fingerprint,
)

from orcapod.channels import Channel
from orcapod.contexts import get_default_type_converter
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import ExplodeRepeatedTagWarning, InputValidationError
from orcapod.operators import Batch, Explode, Rejoin
from orcapod.pipeline import PipelineJob
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.sources import ArrowTableSource, DeltaTableSource
from orcapod.system_constants import constants


def _raw(**values: Any) -> ArrowTableStream:
    return ArrowTableStream(
        pa.table({"group": ["a"], "site": [1], **values}), tag_columns=["group", "site"]
    )


def test_expanding_one_parent_preserves_arrow_fields_and_list_order() -> None:
    int_items = pa.large_list(pa.field("item", pa.int8(), nullable=False))
    nested = pa.large_list(pa.large_list(pa.string()))
    stream = ArrowTableSource(
        pa.table(
            {
                "group": ["a", "b"],
                "site": [1, 2],
                "small": pa.array([[5, 4], [3, 2]], int_items),
                "nested": pa.array([[["b"], [None]], [[], ["c"]]], nested),
                "fixed": pa.array(
                    [[0, 0], [4, 7], [8, 1]], pa.list_(pa.uint8(), 2)
                ).slice(1),
                "note": ["left", "right"],
            }
        ),
        tag_columns=["group", "site"],
        tag_only_columns=True,
    )
    op = Explode("small", "nested", "fixed", index_tag="part")
    actual = op.unary_static_process(stream)
    table = actual.as_table(columns={"source": True, "system_tags": True})
    assert table["part"].to_pylist() == [0, 1, 0, 1]
    assert table["small"].to_pylist() == [5, 4, 3, 2]
    assert table["nested"].to_pylist() == [["b"], [None], [], ["c"]]
    assert table["fixed"].to_pylist() == [4, 7, 8, 1]
    assert table["note"].to_pylist() == ["left", "left", "right", "right"]
    assert table.schema.field("part") == pa.field("part", pa.int64(), nullable=False)
    assert table.schema.field("small") == pa.field("small", pa.int8(), nullable=False)
    assert table.schema.field("nested") == pa.field(
        "nested", pa.large_list(pa.large_string()), nullable=False
    )
    assert table.schema.field("fixed").type == pa.uint8()
    token = constants.SOURCE_PREFIX + "small"
    parents = stream.as_table(columns={"source": True})[token].to_pylist()
    assert table[token].to_pylist() == [
        f"{parent}[{i}]" for parent in parents for i in range(2)
    ]
    assert op.output_schema(stream, all_info=True) == actual.output_schema(
        all_info=True
    )
    assert ordered_rows_fingerprint(async_rows(op, stream)) == ordered_rows_fingerprint(
        list(actual.iter_data())
    )


def test_empty_parent_emits_no_rows_and_keeps_the_next_parents_exact_bits() -> None:
    timestamps = pa.large_list(pa.time64("ns"))
    stream = ArrowTableSource(
        pa.table(
            {
                "group": ["empty", "present"],
                "site": [1, 2],
                "times": pa.array([[], [1, 2]], timestamps),
                "values": [[], [5, 7]],
            }
        ),
        tag_columns=["group", "site"],
        tag_only_columns=True,
    )
    op = Explode("times", "values", tag_from="times")
    table = op(stream).as_table()
    assert table["group"].to_pylist() == ["present", "present"]
    assert table["times"].cast(pa.int64()).to_pylist() == [1, 2]
    assert table.schema.field("times") == pa.field(
        "times", pa.time64("ns"), nullable=False
    )
    assert ordered_rows_fingerprint(async_rows(op, stream)) == ordered_rows_fingerprint(
        list(op(stream).iter_data())
    )


def test_schema_prediction_does_not_read_input_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = _raw(
        first=pa.array([[1]], pa.list_(pa.field("item", pa.int8(), nullable=False))),
        second=[[2, 3]],
    )
    op = Explode("first", "second", index_tag="part")

    def unexpected_read(*args: object, **kwargs: object) -> None:
        pytest.fail("Schema prediction tried to read input")

    monkeypatch.setattr(stream, "as_table", unexpected_read)
    predicted = op(stream).output_schema()
    assert predicted[0]["part"] is int
    assert predicted[1]["first"] is int


def test_misaligned_list_tokens_are_refused() -> None:
    stream = ArrowTableStream(
        pa.table({"group": ["a"], "values": [[1, 2]]}),
        tag_columns=["group"],
        source_info={"values": ["token"]},
    )
    with pytest.raises(
        InputValidationError, match="source-info length for column 'values'"
    ):
        stream.explode("values", index_tag="part").as_table()


def test_existing_tag_normalizes_to_a_positional_column() -> None:
    stream = make_source(PARALLEL_LISTS)
    implicit = stream.explode("d1", tag_from="t2")
    positional = stream.explode("t2", "d1", "d1")
    op = implicit.producer
    positional_op = positional.producer
    assert isinstance(op, Explode) and isinstance(positional_op, Explode)
    assert op.to_config() == positional_op.to_config()
    assert op.to_config()["config"] == {"columns": ["d1", "t2"]}
    assert (
        Explode.from_config(op.to_config()).identity_structure()
        == op.identity_structure()
    )
    assert implicit.pipeline_hash() == positional.pipeline_hash()
    assert implicit.content_hash() == positional.content_hash()
    assert implicit.as_table().equals(positional.as_table())


def test_requires_an_expanded_tag_or_a_tag_option() -> None:
    stream = make_source(PARALLEL_LISTS)
    with pytest.raises(InputValidationError, match="expand a list-valued tag"):
        stream.explode("d1", "d2")
    with pytest.raises(ValueError, match="mutually exclusive"):
        Explode("d1", index_tag="member", tag_from="t2")
    with pytest.raises(InputValidationError, match="index tag 'k' already exists"):
        stream.explode("d1", index_tag="k")


def test_saved_job_loads_the_promoting_operator_and_runs_it(tmp_path: Path) -> None:
    path = tmp_path / "samples"
    write_deltalake(
        str(path),
        pa.table(
            {
                "group": ["a", "b"],
                "run": [1, 2],
                "sample": [["x", "y"], ["z"]],
                "score": [[1, 2], [3]],
                "weight": [[6, 5], [4]],
            }
        ),
    )
    source = DeltaTableSource(
        str(path), tag_columns=["group", "run"], tag_only_columns=True
    )
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="expansion", database=database)
    with job:
        _ = source.explode("weight", "score", tag_from="sample", label="expand")
    job.run()
    original = job.nodes["expand"]
    config_path = tmp_path / "job.json"
    job.save(config_path)
    loaded = PipelineJob.load(config_path, database=database)
    restored = loaded.nodes["expand"]
    op = restored.producer
    assert isinstance(op, Explode)
    assert op.to_config()["config"] == {
        "columns": ["score", "weight"],
        "tag_from": "sample",
    }
    assert restored.pipeline_hash() == original.pipeline_hash()
    assert restored.content_hash() == original.content_hash()
    loaded.run(load_only=True)
    assert ordered_rows_fingerprint(
        list(restored.iter_data())
    ) == ordered_rows_fingerprint(list(original.iter_data()))


def test_repeated_values_warn_once_across_expanded_tag_columns() -> None:
    stream = ArrowTableStream(
        pa.table({"a": [["x", "x"]], "b": [[1, 1]], "value": [[3, 4]]}),
        tag_columns=["a", "b"],
    )
    op = Explode("b", "a", "value")
    with pytest.warns(ExplodeRepeatedTagWarning, match="tag column 'a'") as warnings:
        assert op(stream).as_table().num_rows == 2
        assert len(async_rows(op, stream)) == 2
    assert len(warnings) == 1


@pytest.mark.asyncio
async def test_row_channel_emits_expansion_before_the_input_ends() -> None:
    source = make_source(PARALLEL_LISTS)
    op = Explode("d1", "d2", index_tag="part")
    upstream: Channel[tuple[TagProtocol, DataProtocol]] = Channel()
    downstream: Channel[tuple[TagProtocol, DataProtocol]] = Channel()
    task = asyncio.create_task(
        op.async_execute(
            [upstream.reader],
            downstream.writer,
            input_pipeline_hashes=[source.pipeline_hash()],
        )
    )
    try:
        await upstream.writer.send(next(iter(source.iter_data())))
        output = downstream.reader.__aiter__()
        first, _ = await asyncio.wait_for(anext(output), timeout=2)
        second, _ = await asyncio.wait_for(anext(output), timeout=2)
        assert (first["part"], second["part"]) == (0, 1)
    finally:
        await upstream.writer.close()
        await task


@pytest.mark.parametrize("source_role", ["data", "plain_tag", "data_tag"])
def test_list_token_and_tag_role(source_role: str) -> None:
    tags = ["group", "site"] if source_role == "data" else ["group", "site", "sample"]
    stream = ArrowTableSource(
        pa.table(
            {
                "group": ["a", "b"],
                "site": [1, 2],
                "sample": ["x", "y"],
                "score": [9, 8],
                "weight": [0.25, 0.5],
            }
        ),
        tag_columns=tags,
        tag_only_columns=["group", "site", "sample"]
        if source_role == "plain_tag"
        else ["group", "site"],
    )
    batch = Batch(2)(stream)
    op = Explode("weight", "score", tag_from="sample")
    out = op.unary_static_process(batch)
    original = stream.as_table(columns={"source": True})
    table = out.as_table(columns={"source": True})
    assert out.keys()[0] == ("group", "site", "sample")
    assert ("sample" in out.keys()[1]) == (source_role != "plain_tag")
    assert table["sample"].to_pylist() == ["x", "y"]
    assert table["group"].to_pylist() == [["a", "b"], ["a", "b"]]
    for name in (
        "score",
        "weight",
        *(("sample",) if source_role != "plain_tag" else ()),
    ):
        token = constants.SOURCE_PREFIX + name
        assert table[token].to_pylist() == original[token].to_pylist()
    assert op.output_schema(batch, all_info=True) == out.output_schema(all_info=True)
    assert ordered_rows_fingerprint(async_rows(op, batch)) == ordered_rows_fingerprint(
        list(out.iter_data())
    )


@pytest.mark.parametrize(
    ("first", "second", "message"),
    [
        (None, [1], "'first'.*null list"),
        ([], [1], "'first'.*'second'.*tags.*'group': 'a'"),
        ([1, 2], [1], "'first'.*'second'.*tags.*'group': 'a'"),
        ([1, None], [1, 2], "'first'.*null element at position 1"),
    ],
)
def test_invalid_list_shapes(first: Any, second: Any, message: str) -> None:
    kind = pa.list_(pa.int8())
    stream = _raw(first=pa.array([first], kind), second=pa.array([second], kind))
    op = Explode("second", "first", index_tag="part")
    with pytest.raises(InputValidationError, match=message):
        op(stream).as_table()
    with pytest.raises(InputValidationError, match=message):
        async_rows(op, stream)


def test_selected_null_rejected_and_repeated_values_warn_once() -> None:
    op = Explode("value", tag_from="sample")
    kind = pa.list_(pa.float64())
    with pytest.raises(InputValidationError, match="'sample'.*position 1"):
        op(_raw(value=[[1, 2]], sample=pa.array([[1.0, None]], kind))).as_table()
    stream = _raw(
        value=[[1, 2, 3, 4]], sample=[[0.0, -0.0, float("nan"), float("nan")]]
    )
    with pytest.warns(ExplodeRepeatedTagWarning, match="'sample'") as warnings:
        assert op(stream).as_table().num_rows == 4
        assert len(async_rows(op, stream)) == 4
    assert len(warnings) == 1


def test_logical_element_and_empty_result_keep_their_types() -> None:
    converter = get_default_type_converter()
    type_ = converter.python_type_to_arrow_type(list[Path])
    assert isinstance(type_, pa.ExtensionType)
    storage = pa.array([["a", "b"]], type=type_.storage_type)
    stream = _raw(paths=type_.wrap_array(storage), flags=[[True, False]])
    op = Explode("paths", "flags", index_tag="part")
    out = op(stream).as_table()
    assert out.schema.field("paths").type == converter.python_type_to_arrow_type(Path)
    empty = ArrowTableStream(
        stream.as_table().slice(0, 0), tag_columns=["group", "site"]
    )
    assert op(empty).as_table().schema == out.schema


def test_rejoin_can_distinguish_elements_of_one_parent() -> None:
    stream = ArrowTableSource(
        pa.table(
            {
                "group": ["a", "b"],
                "site": [1, 2],
                "left": [[4, 5], [4, 5]],
                "right": [[8, 9], [8, 9]],
            }
        ),
        tag_columns=["group", "site"],
        tag_only_columns=True,
    )
    left = stream.explode("left", index_tag="part").select_data_columns("left")
    right = stream.explode("right", index_tag="part").select_data_columns("right")
    restored = Rejoin()(left, right).as_table()
    assert sorted(zip(restored["group"].to_pylist(), restored["part"].to_pylist())) == [
        ("a", 0),
        ("a", 1),
        ("b", 0),
        ("b", 1),
    ]

    original = stream.as_table(columns={"system_tags": True})
    result = left.as_table(columns={"system_tags": True})
    suffix = constants.BLOCK_SEPARATOR + stream.pipeline_hash().to_hex()
    for name in original.column_names:
        if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX):
            assert result[name + suffix].to_pylist() == [
                parent for parent in original[name].to_pylist() for _ in range(2)
            ]
        elif name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX):
            assert result[name + suffix].to_pylist() == [
                "row_0[0]",
                "row_0[1]",
                "row_1[0]",
                "row_1[1]",
            ]
