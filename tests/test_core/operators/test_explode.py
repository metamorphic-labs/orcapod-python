"""List expansion with typed values, parallel tokens and independent row identities."""

import asyncio
import warnings
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from tests.test_core.operators.several_items import (
    PARALLEL_LISTS,
    async_rows,
    make_source,
    ordered_rows_fingerprint,
)
from tests.test_core.operators.test_record_batch_execution import run_on_channels

from orcapod.channels import Channel
from orcapod.contexts import get_default_type_converter
from orcapod.core.datagrams import Data, Tag
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.streams.base import typed_zero_row_table
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import ExplodeRepeatedTagWarning, InputValidationError
from orcapod.operators import Batch, Explode, GroupBy, Index, Rejoin
from orcapod.pipeline import PipelineJob
from orcapod.protocols.core_protocols import DataProtocol, StreamProtocol, TagProtocol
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
    assert op.output_schema(
        stream, columns={"system_tags": True}
    ) == actual.output_schema(columns={"system_tags": True})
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
                "times": pa.array([[], [2, 1]], timestamps),
                "values": [[], [5, 7]],
            }
        ),
        tag_columns=["group", "site"],
        tag_only_columns=True,
    )
    op = Explode("times", "values", tag_from="times")
    table = op(stream).as_table()
    assert table["group"].to_pylist() == ["present", "present"]
    assert table["times"].cast(pa.int64()).to_pylist() == [2, 1]
    assert table.schema.field("times") == pa.field(
        "times", pa.time64("ns"), nullable=False
    )
    rows = async_rows(op, stream)
    assert [tag.as_table()["times"].cast(pa.int64())[0].as_py() for tag, _ in rows] == [
        2,
        1,
    ]
    assert ordered_rows_fingerprint(rows) == ordered_rows_fingerprint(
        list(op(stream).iter_data())
    )


@pytest.mark.parametrize("items", [[], [None]], ids=["empty", "null-element"])
def test_inferred_null_child_has_a_nullable_preview(items: list[None]) -> None:
    stream = _raw(values=[items], weights=[[1] * len(items)])
    op = Explode("values", "weights", index_tag="part")
    expanded = op(stream)
    expected = pa.field("values", pa.null())
    preview = expanded.head().table
    assert preview.num_rows == 0
    assert preview.schema.field("values") == expected
    empty = typed_zero_row_table(expanded)
    assert empty is not None and empty.num_rows == 0
    assert empty.schema.field("values") == expected
    if items:
        with pytest.raises(InputValidationError, match="'values'.*null element"):
            expanded.as_table()
        with pytest.raises(InputValidationError, match="'values'.*null element"):
            async_rows(op, stream)
    else:
        assert expanded.as_table().equals(preview)
        assert async_rows(op, stream) == []
        batch_result = run_on_channels(op, [stream], (1,)).as_table()
        assert batch_result.select(preview.column_names).equals(preview)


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
    monkeypatch.setattr(ArrowTableStream, "iter_data", unexpected_read)
    monkeypatch.setattr(ArrowTableStream, "open_channel", unexpected_read)
    predicted = op(stream).output_schema()
    assert predicted[0]["part"] is int
    assert predicted[1]["first"] is int


@pytest.mark.parametrize("aggregation", ["batch", "group_by"])
def test_schema_prediction_projects_aggregated_source_info(aggregation: str) -> None:
    source = ArrowTableSource(
        pa.table(
            {"group": ["a", "a"], "site": [1, 2], "score": [9, 8], "weight": [2, 4]}
        ),
        tag_columns=["group", "site"],
        tag_only_columns=True,
    )
    stream = (
        Batch(2)(source) if aggregation == "batch" else GroupBy(by=["group"])(source)
    )
    op = Explode("weight", "score", index_tag="part")
    config = {"source": True}
    actual = op.static_process(stream)
    assert op.output_schema(stream) == actual.output_schema()
    predicted_tags, predicted_data = op(stream).output_schema(columns=config)
    executed_tags, executed_data = actual.output_schema(columns=config)
    assert predicted_tags == executed_tags
    assert {
        name: kind
        for name, kind in predicted_data.items()
        if not name.startswith(constants.SOURCE_PREFIX)
    } == executed_data

    token_names = [constants.SOURCE_PREFIX + name for name in ("score", "weight")]
    table = actual.as_table(columns=config)
    assert table.num_rows == 2
    expected_fields = [pa.field(name, pa.large_string()) for name in token_names]
    assert [table.schema.field(name) for name in token_names] == expected_fields
    empty = typed_zero_row_table(op(stream))
    assert empty is not None and empty.num_rows == 0
    assert [empty.schema.field(name) for name in token_names] == expected_fields

    executed_tokens = get_default_type_converter().arrow_schema_to_python_schema(
        pa.schema(table.schema.field(name) for name in token_names)
    )
    for prediction in (predicted_data, op(stream).output_schema(all_info=True)[1]):
        assert {name: prediction.get(name) for name in token_names} == executed_tokens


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


def test_promoted_data_tag_drops_redundant_positional_name() -> None:
    stream = _raw(x=[[1, 2]], w=[[3, 4]], s=[["u", "v"]])
    implicit = stream.explode("x", "w", tag_from="s")
    redundant = stream.explode("s", "x", "w", tag_from="s")
    op = redundant.producer
    other = implicit.producer
    assert isinstance(op, Explode) and isinstance(other, Explode)
    assert op.to_config() == other.to_config()
    assert op.to_config()["config"] == {"columns": ["w", "x"], "tag_from": "s"}
    assert implicit.pipeline_hash() == redundant.pipeline_hash()
    assert implicit.content_hash() == redundant.content_hash()
    assert implicit.as_table().equals(redundant.as_table())
    assert ordered_rows_fingerprint(async_rows(op, stream)) == ordered_rows_fingerprint(
        async_rows(other, stream)
    )


def test_promoted_data_tag_alone_round_trips_its_canonical_config() -> None:
    stream = _raw(s=[["u", "v"]], value=[10])
    out = stream.explode("s", tag_from="s")
    op = out.producer
    assert isinstance(op, Explode)
    config = op.to_config()
    assert config["config"] == {"columns": [], "tag_from": "s"}
    restored = Explode.from_config(config)(stream)
    assert restored.pipeline_hash() == out.pipeline_hash()
    assert restored.as_table().equals(out.as_table())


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


def test_repeated_tag_warning_is_independent_of_batch_cuts() -> None:
    stream = ArrowTableStream(
        pa.table(
            {
                "a": [[1, 2], [3, 4], [5, 5]],
                "b": [[6, 7], [8, 8], [9, 10]],
                "x": [[11, 12], [13, 14], [15, 16]],
                "w": [[17, 18], [19, 20], [21, 22]],
            }
        ),
        tag_columns=["b", "a"],
    )
    with pytest.warns(ExplodeRepeatedTagWarning, match="tag column 'b'") as sync:
        assert stream.explode("b", "x", "a", "w").as_table().num_rows == 6
    with pytest.warns(ExplodeRepeatedTagWarning, match="tag column 'b'") as rows:
        assert len(async_rows(Explode("b", "x", "a", "w"), stream)) == 6
    assert [str(w.message) for w in sync] == [str(rows[0].message)]
    assert len(rows) == 1
    for sizes in (None, (1,), (2, 1), (1, 2)):
        with pytest.warns(ExplodeRepeatedTagWarning, match="tag column 'b'") as batches:
            result = run_on_channels(Explode("b", "x", "a", "w"), [stream], sizes)
            assert result.as_table().num_rows == 6
        assert [str(w.message) for w in batches] == [str(sync[0].message)]


@pytest.mark.parametrize(
    ("invalid_values", "error"),
    [
        (None, "null list"),
        ([5], "list lengths differ"),
        ([5, None], "null element at position 1"),
    ],
)
@pytest.mark.parametrize("first_parent_repeats", [True, False])
def test_repeated_tag_warning_before_invalid_parent_is_independent_of_batch_cuts(
    invalid_values: list[int | None] | None, error: str, first_parent_repeats: bool
) -> None:
    table = pa.table(
        {
            "group": ["valid", "invalid", "later"],
            "tag": [[1, 1 if first_parent_repeats else 0], [2, 2], [3, 4]],
            "value": [[3, 4], invalid_values, [7]],
        }
    )
    stream = ArrowTableStream(table, tag_columns=["group", "tag"])
    repeated = ArrowTableStream(
        pa.table({"group": ["valid"], "tag": [[1, 1]], "value": [[3, 4]]}),
        tag_columns=["group", "tag"],
    )
    errors = []
    messages = []
    for route in ("sync", "row", "whole-batch", "one-row-batches"):
        op = Explode("tag", "value")

        def count_rows(source: StreamProtocol) -> int:
            if route == "sync":
                return op(source).as_table().num_rows
            if route == "row":
                return len(async_rows(op, source))
            sizes = (3,) if route == "whole-batch" else (1,)
            return run_on_channels(op, [source], sizes).as_table().num_rows

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ExplodeRepeatedTagWarning)
            with pytest.raises(InputValidationError, match=error) as exc:
                count_rows(stream)
        errors.append(str(exc.value))
        messages.append(
            [str(w.message) for w in caught if w.category is ExplodeRepeatedTagWarning]
        )
        if first_parent_repeats:
            with warnings.catch_warnings():
                warnings.simplefilter("error", ExplodeRepeatedTagWarning)
                assert count_rows(repeated) == 2
        else:
            with pytest.warns(
                ExplodeRepeatedTagWarning, match="tag column 'tag'"
            ) as retry:
                assert count_rows(repeated) == 2
            assert len(retry) == 1

    assert len(set(errors)) == 1
    assert len(messages[0]) == int(first_parent_repeats)
    assert messages == [messages[0]] * 4


@pytest.mark.parametrize(
    "second_value", [[4, 5], [4, None]], ids=["later-repeat", "later-null-element"]
)
def test_source_info_length_error_precedes_later_parent_validation_and_warnings(
    second_value: list[int | None],
) -> None:
    stream = ArrowTableStream(
        pa.table(
            {
                "group": ["a", "b"],
                "site": [1, 2],
                "tag": [[1], [2, 2]],
                "value": [[3], second_value],
            }
        ),
        tag_columns=["group", "site", "tag"],
        source_info={"value": ["token1", "token2"]},
    )
    repeated = ArrowTableStream(
        pa.table({"group": ["b"], "site": [2], "tag": [[2, 2]], "value": [[4, 5]]}),
        tag_columns=["group", "site", "tag"],
    )
    expected_error = (
        "Explode: source-info length for column 'value' is 2, expected 1, "
        "input row tags {'group': 'a', 'site': 1, 'tag': [1]}"
    )
    for route in ("sync", "row", "whole-batch", "one-row-batches"):
        op = Explode("tag", "value")

        def count_rows(source: StreamProtocol) -> int:
            if route == "sync":
                return op(source).as_table().num_rows
            if route == "row":
                return len(async_rows(op, source))
            sizes = (2,) if route == "whole-batch" else (1,)
            return run_on_channels(op, [source], sizes).as_table().num_rows

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ExplodeRepeatedTagWarning)
            with pytest.raises(InputValidationError) as exc:
                count_rows(stream)
        assert str(exc.value) == expected_error, route
        assert not [w for w in caught if w.category is ExplodeRepeatedTagWarning], route
        with pytest.warns(ExplodeRepeatedTagWarning, match="tag column 'tag'") as retry:
            assert count_rows(repeated) == 2
        assert len(retry) == 1, route


@pytest.mark.parametrize("route", ["sync", "whole-batch", "one-row-batches", "row"])
def test_source_info_length_error_precedes_repeat_warning_in_same_parent(
    route: str,
) -> None:
    stream = ArrowTableStream(
        pa.table({"group": ["bad"], "site": [1], "tag": [[2, 2]], "value": [[4, 5]]}),
        tag_columns=["group", "site", "tag"],
        source_info={"value": ["short"]},
    )
    op = Explode("tag", "value")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ExplodeRepeatedTagWarning)
        with pytest.raises(
            InputValidationError,
            match="source-info length for column 'value' is 1, expected 2",
        ):
            if route == "sync":
                op(stream).as_table()
            elif route == "row":
                async_rows(op, stream)
            else:
                sizes = None if route == "whole-batch" else (1,)
                run_on_channels(op, [stream], sizes)
    assert not [w for w in caught if w.category is ExplodeRepeatedTagWarning]


@pytest.mark.parametrize("token", ["", None], ids=["empty", "null"])
def test_missing_scalar_source_info_matches_index(token: str | None) -> None:
    kind = pa.list_(pa.int64())
    table = pa.table(
        {"group": ["a"], "site": [1], "x": [[1, 2]], "w": [[3, 4]]},
        schema=pa.schema(
            [
                pa.field("group", pa.string()),
                pa.field("site", pa.int64()),
                pa.field("x", kind, nullable=False),
                pa.field("w", kind, nullable=False),
            ]
        ),
    )
    tags = ["group", "site"]
    stream = ArrowTableStream(table, tag_columns=tags, source_info={"x": token})
    token_field = pa.field(constants.SOURCE_PREFIX + "x", pa.large_string())
    op = Explode("x", "w", index_tag="part")

    def tokens(result: pa.Table) -> list[Any]:
        assert result.schema.field(token_field.name) == token_field
        return result[token_field.name].to_pylist()

    def row_tokens(operator: Explode | Index) -> list[Any]:
        return [
            value
            for _, data in async_rows(operator, stream)
            for value in tokens(data.as_table(columns={"source": True}))
        ]

    indexes = [Index("x", i) for i in range(2)]
    indexed_sync = [
        value
        for index in indexes
        for value in tokens(index(stream).as_table(columns={"source": True}))
    ]
    indexed_rows = [value for index in indexes for value in row_tokens(index)]
    assert indexed_sync == indexed_rows == [None, None]
    expanded = op(stream)
    assert expanded.output_schema(columns={"source": True})[1][token_field.name] == (
        str | None
    )
    assert tokens(expanded.as_table(columns={"source": True})) == indexed_sync
    assert row_tokens(op) == indexed_rows
    for sizes in (None, (1,)):
        result = run_on_channels(op, [stream], sizes)
        assert tokens(result.as_table(columns={"source": True})) == indexed_sync

    predicted = typed_zero_row_table(expanded)
    assert predicted is not None and predicted.num_rows == 0
    assert tokens(predicted) == []
    empty = ArrowTableStream(
        table.slice(0, 0), tag_columns=tags, source_info={"x": token}
    )
    assert tokens(op(empty).as_table(columns={"source": True})) == []
    assert (
        tokens(run_on_channels(op, [empty], None).as_table(columns={"source": True}))
        == []
    )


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
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    else:
        await upstream.writer.close()
        await asyncio.wait_for(task, timeout=2)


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
    config = {"system_tags": True}
    assert op.output_schema(batch, columns=config) == out.output_schema(columns=config)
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


def test_list_of_sets_preserves_the_exact_set_type() -> None:
    converter = get_default_type_converter()
    outer = converter.python_type_to_arrow_type(list[set[np.int8]])
    inner = converter.python_type_to_arrow_type(set[np.int8])
    assert isinstance(outer, pa.ExtensionType)
    assert isinstance(inner, pa.ExtensionType)
    assert inner.storage_type == pa.large_list(pa.int8())
    values = outer.wrap_array(pa.array([[[1, 3], []]], outer.storage_type))
    stream = _raw(values=values, flags=[[True, False]])
    op = Explode("values", "flags", index_tag="part")
    expanded = op(stream)
    expected_field = pa.field("values", inner, nullable=False)

    empty = typed_zero_row_table(expanded)
    assert empty is not None and empty.num_rows == 0
    assert empty.schema.field("values") == expected_field
    preview = expanded.head().table
    assert preview.num_rows == 0
    assert preview.schema.field("values") == expected_field
    assert expanded.output_schema()[1]["values"] == set[int]

    table = expanded.as_table()
    assert table.schema.field("values") == expected_field
    assert table["values"].to_pylist() == [[1, 3], []]
    rows = async_rows(op, stream)
    assert [data["values"] for _, data in rows] == [{1, 3}, set()]
    for _, data in rows:
        assert data.as_table().schema.field("values") == expected_field
    batch = run_on_channels(op, [stream], (1,)).as_table()
    assert batch.select(table.column_names).equals(table)


def test_outer_set_is_refused() -> None:
    kind = get_default_type_converter().python_type_to_arrow_type(set[int])
    assert isinstance(kind, pa.ExtensionType)
    values = kind.wrap_array(pa.array([[1, 2]], kind.storage_type))
    stream = _raw(values=values, flags=[[True, False]])
    op = Explode("values", "flags", index_tag="part")
    with pytest.raises(InputValidationError, match="'values' must be a list column"):
        op(stream)
    with pytest.raises(InputValidationError, match="'values' must be a list column"):
        async_rows(op, stream)


def test_nested_logical_values_keep_the_inner_source_info_list() -> None:
    converter = get_default_type_converter()
    outer = converter.python_type_to_arrow_type(list[list[Path]])
    inner = converter.python_type_to_arrow_type(list[Path])
    assert isinstance(outer, pa.ExtensionType)
    paths = outer.wrap_array(pa.array([[["a", "b"], []]], outer.storage_type))
    token_name = constants.SOURCE_PREFIX + "paths"
    token_type = pa.large_list(pa.large_string())
    stream = ArrowTableStream(
        pa.table(
            {"group": ["a"], "site": [1], "paths": paths, "flags": [[True, False]]}
        ),
        tag_columns=["group", "site"],
        source_info={"paths": [["token-a", "token-b"], []]},
    )
    op = Explode("paths", "flags", index_tag="part")
    expanded = op(stream)
    table = expanded.as_table(columns={"source": True})
    expected_tokens = [["token-a", "token-b"], []]
    assert table.schema.field("paths").type == inner
    assert table.schema.field(token_name).type == token_type
    assert expanded.output_schema(columns={"source": True})[1][token_name] == (
        list[str] | None
    )
    assert table[token_name].to_pylist() == expected_tokens
    rows = async_rows(op, stream)
    assert [data["paths"] for _, data in rows] == [[Path("a"), Path("b")], []]
    assert [data.source_info()["paths"] for _, data in rows] == expected_tokens
    for _, data in rows:
        row = data.as_table(columns={"source": True})
        assert row.schema.field("paths").type == inner
        assert row.schema.field(token_name).type == token_type
    empty = typed_zero_row_table(expanded)
    assert empty is not None and empty.num_rows == 0
    assert empty.schema.field("paths").type == inner
    assert empty.schema.field(token_name).equals(
        table.schema.field(token_name), check_metadata=True
    )


async def _expand_row(
    op: Explode, tag: TagProtocol, data: DataProtocol
) -> list[tuple[TagProtocol, DataProtocol]]:
    upstream: Channel[tuple[TagProtocol, DataProtocol]] = Channel(buffer_size=4)
    downstream: Channel[tuple[TagProtocol, DataProtocol]] = Channel(buffer_size=4)
    await upstream.writer.send((tag, data))
    await upstream.writer.close()
    await op.async_execute(
        [upstream.reader],
        downstream.writer,
        input_pipeline_hashes=[_raw(value=[1]).pipeline_hash()],
    )
    return await downstream.reader.collect()


@pytest.mark.asyncio
async def test_row_channel_suffixes_bare_system_record_ids() -> None:
    record = constants.SYSTEM_TAG_RECORD_ID_PREFIX
    source = constants.SYSTEM_TAG_SOURCE_ID_PREFIX
    tag = Tag({"group": "a", "site": 1}, system_tags={record: "row_3", source: "s"})
    data = Data(pa.table({"x": [[1, 2]], "w": [[3, 4]]}))
    rows = await _expand_row(Explode("x", "w", index_tag="part"), tag, data)
    suffix = constants.BLOCK_SEPARATOR + _raw(value=[1]).pipeline_hash().to_hex()
    assert [
        tag.as_table(columns={"system_tags": True})[record + suffix][0].as_py()
        for tag, _ in rows
    ] == ["row_3[0]", "row_3[1]"]
    assert [
        tag.as_table(columns={"system_tags": True})[source + suffix][0].as_py()
        for tag, _ in rows
    ] == ["s", "s"]


@pytest.mark.asyncio
async def test_row_channel_takes_data_tag_values_from_data() -> None:
    tag = Tag({"group": "a", "x": [0, 1], "site": 1})
    data = Data(pa.table({"x": [[8, 9]], "w": [[10, 11]]}))
    rows = await _expand_row(Explode("x", "w"), tag, data)
    assert [(tag["x"], data["x"], data["w"]) for tag, data in rows] == [
        (8, 8, 10),
        (9, 9, 11),
    ]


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
