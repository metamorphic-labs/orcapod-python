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
from orcapod.utils.arrow_utils import add_system_tag_columns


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


def test_join_extends_complete_identifier_pairs() -> None:
    """Join extends each source's qualified source-ID and record-ID pair."""
    left = ArrowTableSource(pa.table({"x": [1]}), source_id="left")
    right = ArrowTableSource(pa.table({"y": [2]}), source_id="right")
    config = {"system_tags": True}
    joined = Join()(left, right).as_table(columns=config)
    system_tags = {
        name: value
        for name, value in joined.to_pylist()[0].items()
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    }
    ordered = sorted((left, right), key=lambda stream: stream.pipeline_hash().to_hex())
    expected = {
        f"{name}::{stream.pipeline_hash().to_hex()}:{position}": values[0]
        for position, stream in enumerate(ordered)
        for name, values in stream.as_table(columns=config).to_pydict().items()
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    }
    assert len(expected) == 4
    assert system_tags == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("identifier", ["source_id", "record_id"])
@pytest.mark.parametrize("operation", ["join", "merge_join", "batch", "group_by"])
@pytest.mark.parametrize("execution", ["sync", "async"])
async def test_extended_identifier_tags_survive_operator_log(
    identifier: str, operation: str, execution: str
) -> None:
    """A library identifier survives extension, LOG and further operators."""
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

    left: StreamProtocol = ArrowTableSource(
        pa.table({"k": [1, 2], "x": [3, 4]}),
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="left",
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
    prefix = f"{constants.SYSTEM_TAG_PREFIX}{identifier}{constants.BLOCK_SEPARATOR}"
    (base_name,) = (
        name for name in left.keys(columns=config)[0] if name.startswith(prefix)
    )
    path = f"{base_name}{constants.BLOCK_SEPARATOR}{left.pipeline_hash().to_hex()}"
    [extended_name] = [
        name
        for name in expected.column_names
        if name == path or name.startswith(path + constants.FIELD_SEPARATOR)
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

    source = ArrowTableSource(pa.table({"x": [1]}), source_id="original")
    detached = Batch(batch_size=1)(source).as_table(columns={"system_tags": True})
    (name,) = (c for c in detached.column_names if c.startswith("_tag_source_id"))

    with pytest.raises(InputValidationError, match=rf"{re.escape(name)}.*reserved"):
        _ = ArrowTableStream(detached.select(["x", name]))
