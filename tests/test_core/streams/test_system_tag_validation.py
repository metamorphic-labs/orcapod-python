"""System-tag validation on raw Arrow streams (ITL-1341)."""

from __future__ import annotations

import re
from typing import cast

import pyarrow as pa
import pytest

from orcapod.core.operators import Join
from orcapod.core.streams import ArrowTableStream
from orcapod.errors import InputValidationError
from orcapod.sources import ArrowTableSource, DataFrameSource, DictSource
from orcapod.system_constants import constants
from orcapod.utils.arrow_utils import add_system_tag_columns, system_tag_column_names

SOURCE_ID, RECORD_ID = system_tag_column_names("origin")


@pytest.mark.parametrize(
    ("dtype", "values", "nullable", "message"),
    [
        (pa.float64(), [1.5], False, "string"),
        (pa.string(), [None], False, "null values"),
        (pa.string(), [None], True, "null values"),
    ],
)
@pytest.mark.parametrize("nominated", [False, True])
def test_invalid_system_tags_are_refused_at_construction(
    dtype: pa.DataType,
    values: list[object],
    nullable: bool,
    message: str,
    nominated: bool,
) -> None:
    """Both ways of defining a system tag validate its field and values."""
    name = "st" if nominated else f"{constants.SYSTEM_TAG_PREFIX}st"
    table = add_system_tag_columns(pa.table({"x": [1]}), "origin", "source", ["row"])
    table = table.append_column(
        pa.field(name, dtype, nullable=nullable), pa.array(values, type=dtype)
    )
    with pytest.raises(InputValidationError, match=rf"_tag_st.*{message}"):
        ArrowTableStream(table, system_tag_columns=[name] if nominated else ())


@pytest.mark.parametrize("name", [SOURCE_ID, RECORD_ID])
def test_a_system_tag_id_requires_its_partner(name: str) -> None:
    """Report the present column when either partner is missing."""
    table = pa.table({"x": [1]}).append_column(
        pa.field(name, pa.string(), nullable=False), pa.array(["id"])
    )
    with pytest.raises(InputValidationError, match=re.escape(name)):
        ArrowTableStream(table)


def test_pairing_uses_the_full_provenance_path() -> None:
    """A second source ID cannot be paired with a record ID of another path."""
    table = add_system_tag_columns(pa.table({"x": [1]}), "origin", "source", ["row"])
    unpaired, _ = system_tag_column_names("origin::branch:1")
    table = table.append_column(
        pa.field(unpaired, pa.string(), nullable=False), pa.array(["id"])
    )
    with pytest.raises(InputValidationError, match=re.escape(unpaired)):
        ArrowTableStream(table)


def test_nullable_string_field_is_preserved_when_values_are_present() -> None:
    """Wrapping a raw stream preserves the declaration of a valid string tag."""
    name = f"{constants.SYSTEM_TAG_PREFIX}label"
    table = pa.table({"x": [1], name: ["custom"]})
    stream = ArrowTableStream(table)
    result = stream.as_table(columns={"system_tags": True})
    assert result.schema.field(name).equals(pa.field(name, pa.large_string()))


@pytest.mark.asyncio
@pytest.mark.parametrize("source_type", [ArrowTableSource, DataFrameSource, DictSource])
@pytest.mark.parametrize("name", ["source_id::external", "record_id::external"])
async def test_source_preserves_nominated_custom_id_tag(
    source_type: type[ArrowTableSource] | type[DataFrameSource] | type[DictSource],
    name: str,
) -> None:
    """Sources nominate custom tags separately from the pair they generate."""
    table = pa.table({"k": [1, 2], "x": [3, 4]}).append_column(
        pa.field(name, pa.string(), nullable=False), pa.array(["a", "b"])
    )
    if issubclass(source_type, DictSource):
        source = source_type(
            table.to_pylist(), tag_columns=["k"], system_tag_columns=[name]
        )
    else:
        source = source_type(table, tag_columns=["k"], system_tag_columns=[name])

    expected_name = f"{constants.SYSTEM_TAG_PREFIX}{name}"
    sync = source.as_table(columns={"system_tags": True})
    asynchronous = pa.Table.from_batches(await source.open_channel().collect())
    for result in (sync, asynchronous):
        assert result[expected_name].to_pylist() == ["a", "b"]
        assert result.schema.field(expected_name).equals(
            pa.field(expected_name, pa.large_string(), nullable=False)
        )


@pytest.mark.parametrize(
    ("source_type", "paired"),
    [(ArrowTableStream, True), (ArrowTableSource, True), (ArrowTableSource, False)],
)
@pytest.mark.parametrize("digest", ["aa", "a" * 64])
def test_accepts_custom_tags_with_provenance_names(
    source_type: type[ArrowTableStream] | type[ArrowTableSource],
    paired: bool,
    digest: str,
) -> None:
    """Names that resemble built-in provenance are valid custom tags."""
    names = (f"source_id::{digest}", f"record_id::{digest}")
    if not paired:
        names = names[:1]
    table = pa.table({"k": [1], "value": [2]})
    for name in names:
        table = table.append_column(
            pa.field(name, pa.large_string(), nullable=False),
            pa.array(["custom"], type=pa.large_string()),
        )

    result = source_type(table, tag_columns=["k"], system_tag_columns=names)
    tagged = result.as_table(columns={"system_tags": True})
    for name in names:
        assert tagged[f"_tag_{name}"].to_pylist() == ["custom"]


def test_join_extends_complete_pairs_and_custom_system_tags() -> None:
    """Joined output can carry multiple valid pairs and preserve custom tags."""
    left_table = add_system_tag_columns(pa.table({"x": [1]}), "left", "l", ["row"])
    left_table = left_table.append_column(
        pa.field("label", pa.string_view(), nullable=False),
        pa.array(["custom"], type=pa.string_view()),
    )
    right_table = add_system_tag_columns(pa.table({"y": [2]}), "right", "r", ["row"])
    left = ArrowTableStream(left_table, system_tag_columns=["label"])
    right = ArrowTableStream(right_table)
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
@pytest.mark.parametrize("raw", [False, True], ids=["source", "raw"])
async def test_extended_custom_id_tags_survive_operator_log(
    custom_name: str, operation: str, execution: str, raw: bool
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
        pa.field(custom_name, pa.string(), nullable=False), pa.array(["a", "b"])
    )
    left: StreamProtocol = (
        ArrowTableStream(table, tag_columns=["k"], system_tag_columns=[custom_name])
        if raw
        else ArrowTableSource(
            table,
            tag_columns=["k"],
            tag_only_columns=True,
            system_tag_columns=[custom_name],
        )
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
    if operation in {"batch", "group_by"}:
        assert extended_name == prefix + suffix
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


def test_detached_custom_id_tag_read_as_raw_requires_its_partner() -> None:
    """A detached table can no longer distinguish a custom tag from a raw ID."""
    from orcapod.operators import Batch

    table = pa.table({"x": [1], "source_id": ["custom"]})
    source = ArrowTableStream(table, system_tag_columns=["source_id"])
    detached = Batch(batch_size=1)(source).as_table(columns={"system_tags": True})
    _, partner = system_tag_column_names(source.pipeline_hash().to_hex())

    with pytest.raises(InputValidationError, match=re.escape(partner)):
        _ = ArrowTableStream(detached)
