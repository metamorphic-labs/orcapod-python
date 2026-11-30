"""System-tag validation on raw Arrow streams (ITL-1341)."""

from __future__ import annotations

import re
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.core.operators import Join
from orcapod.core.streams import ArrowTableStream
from orcapod.errors import InputValidationError
from orcapod.sources import ArrowTableSource
from orcapod.system_constants import constants
from orcapod.utils.arrow_utils import add_system_tag_columns, system_tag_column_names

SOURCE_ID, RECORD_ID = system_tag_column_names("origin")


@pytest.mark.parametrize("name", ["_tag_application", "_tag::application"])
def test_public_stream_refuses_system_tag_names(name: str) -> None:
    with pytest.raises(InputValidationError, match=rf"{name!r}.*reserved"):
        ArrowTableStream(pa.table({"data": [1, 2], name: ["a", "b"]}))


def test_public_stream_has_no_system_tag_columns_argument() -> None:
    constructor: Any = ArrowTableStream
    with pytest.raises(TypeError, match="system_tag_columns"):
        constructor(
            pa.table({"data": [1, 2], "tag": ["a", "b"]}), system_tag_columns=["tag"]
        )


@pytest.mark.parametrize(
    ("dtype", "values", "nullable", "message"),
    [
        (pa.float64(), [1.5], False, "string"),
        (pa.string(), [None], False, "null values"),
        (pa.string(), [None], True, "null values"),
    ],
)
def test_invalid_system_tags_are_refused_at_construction(
    dtype: pa.DataType,
    values: list[object],
    nullable: bool,
    message: str,
) -> None:
    """Internal tables validate system-tag fields and values."""
    name = f"{constants.SYSTEM_TAG_PREFIX}st"
    table = add_system_tag_columns(pa.table({"x": [1]}), "origin", "source", ["row"])
    table = table.append_column(
        pa.field(name, dtype, nullable=nullable), pa.array(values, type=dtype)
    )
    with pytest.raises(InputValidationError, match=rf"_tag_st.*{message}"):
        ArrowTableStream._from_derived_table(table)


def test_nullable_string_field_is_preserved_when_values_are_present() -> None:
    """Wrapping an internal table preserves the declaration of a valid string tag."""
    name = f"{constants.SYSTEM_TAG_PREFIX}label"
    table = pa.table({"x": [1], name: ["custom"]})
    stream = ArrowTableStream._from_derived_table(table)
    result = stream.as_table(columns={"system_tags": True})
    assert result.schema.field(name).equals(pa.field(name, pa.large_string()))


def test_join_extends_complete_pairs_and_custom_system_tags() -> None:
    """Joined output can carry multiple valid pairs and preserve custom tags."""
    left_table = add_system_tag_columns(pa.table({"x": [1]}), "left", "l", ["row"])
    left_table = left_table.append_column(
        pa.field("_tag_label", pa.string_view(), nullable=False),
        pa.array(["custom"], type=pa.string_view()),
    )
    right_table = add_system_tag_columns(pa.table({"y": [2]}), "right", "r", ["row"])
    left = ArrowTableStream._from_derived_table(left_table)
    right = ArrowTableStream._from_derived_table(right_table)
    joined = Join()(left, right).as_table(columns={"system_tags": True})
    system_names = [
        name
        for name in joined.column_names
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    ]
    assert len(system_names) == 5
    custom = next(name for name in system_names if name.startswith("_tag_label::"))
    assert joined.column(custom).to_pylist() == ["custom"]


@pytest.mark.asyncio
@pytest.mark.parametrize("custom_name", ["source_id", "record_id"])
@pytest.mark.parametrize("operation", ["join", "merge_join", "batch", "group_by"])
@pytest.mark.parametrize("execution", ["sync", "async"])
async def test_extended_custom_id_tags_survive_operator_log(
    custom_name: str, operation: str, execution: str
) -> None:
    """An ordinary custom string tag survives extension, LOG and further operators."""
    from orcapod.channels import Channel, ReadableChannel
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.operators import Batch, GroupBy, MergeJoin, SelectDataColumns
    from orcapod.protocols.core_protocols import (
        DataProtocol,
        StreamProtocol,
        TagProtocol,
    )
    from orcapod.types import CacheMode

    table = pa.table({"k": [1, 2], "x": [3, 4]}).append_column(
        pa.field(f"_tag_{custom_name}", pa.string(), nullable=False),
        pa.array(["a", "b"]),
    )
    left: StreamProtocol = ArrowTableStream._from_derived_table(
        table, tag_columns=["k"]
    )
    right: StreamProtocol = ArrowTableSource(
        pa.table({"k": [1, 2], "y": [5, 6]}),
        tag_columns=["k"],
        tag_only_columns=True,
    )
    if operation == "join":
        operator, inputs = Join(), (left, right)
    elif operation == "merge_join":
        operator, inputs = MergeJoin(), (left, right)
    elif operation == "batch":
        operator, inputs = Batch(batch_size=1), (left,)
    else:
        operator, inputs = GroupBy(by=["k"]), (left,)

    config = {"system_tags": True}
    expected = operator(*inputs).as_table(columns=config)
    suffix = left.pipeline_hash().to_hex()
    prefix = f"{constants.SYSTEM_TAG_PREFIX}{custom_name}{constants.BLOCK_SEPARATOR}"
    [extended_name] = [
        name
        for name in expected.column_names
        if name == prefix + suffix
        or name.startswith(prefix + suffix + constants.FIELD_SEPARATOR)
        and constants.BLOCK_SEPARATOR not in name[len(prefix) :]
    ]
    assert expected[extended_name].null_count == 0
    projected = SelectDataColumns(["x"])(operator(*inputs)).as_table(columns=config)
    assert projected[extended_name].equals(expected[extended_name])

    store = InMemoryArrowDatabase()
    node = OperatorJobNode(
        operator, inputs, pipeline_database=store, cache_mode=CacheMode.LOG
    )
    if execution == "sync":
        output = node.execute(*inputs).as_table(columns=config)
    else:
        readers: list[ReadableChannel[tuple[TagProtocol, DataProtocol]]] = []
        for stream in inputs:
            incoming = Channel[tuple[TagProtocol, DataProtocol]](buffer_size=4)
            for row in stream.iter_data():
                await incoming.writer.send(row)
            await incoming.writer.close()
            readers.append(incoming.reader)
        outgoing = Channel[tuple[TagProtocol, DataProtocol]](buffer_size=4)
        await node.async_execute(readers, outgoing.writer)
        assert len(await outgoing.reader.collect()) == expected.num_rows
        output = node.as_table(columns=config)
    store.flush()
    [path] = store.list_table_paths()
    stored = store.get_all_records(path, record_id_column="_record_hash")
    assert stored is not None
    for actual in (output, stored):
        assert actual.schema.field(extended_name).equals(
            expected.schema.field(extended_name), check_metadata=True
        )
        assert sorted(cast("list[str]", actual[extended_name].to_pylist())) == sorted(
            cast("list[str]", expected[extended_name].to_pylist())
        )


def test_public_stream_refuses_a_detached_system_tag() -> None:
    """A detached system-tag column still belongs to Orcapod."""
    from orcapod.operators import Batch

    table = pa.table({"x": [1], "_tag_source_id": ["derived"]})
    source = ArrowTableStream._from_derived_table(table)
    detached = Batch(batch_size=1)(source).as_table(columns={"system_tags": True})
    (name,) = (c for c in detached.column_names if c.startswith("_tag_source_id"))

    with pytest.raises(InputValidationError, match=rf"{re.escape(name)}.*reserved"):
        _ = ArrowTableStream(detached)
