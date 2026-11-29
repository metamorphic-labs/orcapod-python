"""Every operator's async path yields exactly the rows of its sync path (ITL-837).

For the same inputs, ``async_execute`` must produce rows whose Arrow types,
nullability, column order, system tags, source info and Tag/Data content hashes
equal those of ``op(...).iter_data()``. A result must not depend on the path
the data took: ``Data.content_hash()`` is the input hash a downstream function
node stores, so any difference breaks cache hits between sync and async runs.

The inputs cover narrow integers, ``float32``, ``string`` and ``large_string``,
``binary``, ``list`` and ``large_list`` (with nullable and non-nullable items), a
struct, a logical type (``Path``), and nullable and non-nullable columns.
"""

from __future__ import annotations

import asyncio
import decimal
import itertools
import math
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, TypeAlias, cast

import pyarrow as pa
import pytest

from orcapod.channels import Channel
from orcapod.contexts import (
    get_default_arrow_hasher,
    get_default_context,
    get_default_type_converter,
)
from orcapod.core.cached_function_pod import CachedFunctionPod
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.datagrams import Data, Tag
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes import OperatorJobNode
from orcapod.core.nodes.operator_node import _InputTap  # pyright: ignore[reportPrivateUsage]  # Exercise the actual job channel declaration.
from orcapod.core.operators import (
    AddTags,
    Batch,
    DropColumns,
    DropDataColumns,
    DropNulls,
    DropTagColumns,
    Filter,
    GroupBy,
    Index,
    Join,
    MapColumns,
    MapData,
    MapTags,
    MergeJoin,
    Pick,
    PolarsFilter,
    Rejoin,
    SelectColumns,
    SelectDataColumns,
    SelectTagColumns,
    SemiJoin,
    TagBy,
)
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.core.operators.streaming_joins import TRANSPORT_COLUMNS, StreamingJoin
from orcapod.core.record_batch_channels import OutputChannel
from orcapod.core.row_ids import ENTRY_ID_COL, entry_id
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InputValidationError
from orcapod.protocols.core_protocols import (
    DataProtocol,
    StreamProtocol,
    TagProtocol,
)
from orcapod.protocols.core_protocols.streams import RecordBatchInput
from orcapod.types import CacheMode, Condition, col
from orcapod.utils import arrow_utils

from .several_items import (
    CUSTOM_ID_TAG_CASES,
    TIED_JOIN_PROJECTIONS,
    tied_join_custom_id_sources,
)

# The ``semijoin_shared_data_column`` case shares a data column name on purpose; SemiJoin
# warns that it is not a match key (ITL-1088), which is tested in test_semijoin_tag_keys.
# The ``rejoin_differing_*`` cases change a shared tag in one branch on purpose; Rejoin
# warns that such rows are left out (ITL-1355), which is tested in test_rejoin.
pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.SemiJoinIgnoredColumnWarning"),
    pytest.mark.filterwarnings("ignore::orcapod.errors.RejoinDifferingColumnWarning"),
    # PolarsFilter is built here on purpose; the warning of every construction is tested in
    # test_polars_filter_warning.py (ITL-1296).
    pytest.mark.filterwarnings("ignore::orcapod.errors.PolarsFilterWarning"),
]

Row: TypeAlias = tuple[TagProtocol, DataProtocol]
Column: TypeAlias = "pa.Array[Any] | pa.ChunkedArray[Any]"

STRUCT = pa.struct([("x", pa.int8()), ("y", pa.string())])
NON_NULL_ITEMS = pa.list_(pa.field("item", pa.int8(), nullable=False))


def _dict_type(value_type: pa.DataType) -> pa.DataType:
    """The ``list<struct<key, value>>`` encoding orcapod uses for ``dict[str, V]``."""
    return pa.large_list(
        pa.struct(
            [
                pa.field("key", pa.large_string(), nullable=False),
                pa.field("value", value_type),
            ]
        )
    )


def _logical_column(values: list[Any], python_type: Any) -> pa.ChunkedArray[Any]:
    """Build a column of ``values`` in orcapod's logical Arrow type for ``python_type``."""
    return (
        get_default_type_converter()
        .python_dicts_to_arrow_table(
            [{"v": v} for v in values], python_schema={"v": python_type}
        )
        .column("v")
    )


def _source(
    columns: dict[str, Column],
    tags: Sequence[str],
    source_id: str,
    nullable: Sequence[str] = (),
    with_data_tags: bool = False,
) -> ArrowTableSource:
    """Build a source; every column not listed in ``nullable`` is non-nullable.

    Its tags are plain (``tag_only_columns``), as in v0.3, unless ``with_data_tags``
    (ITL-1023): then every tag is also a data column of the same name.
    """
    table = pa.table(list(columns.values()), names=list(columns))
    schema = pa.schema([f.with_nullable(f.name in nullable) for f in table.schema])
    return ArrowTableSource(
        table.cast(schema),
        tag_columns=list(tags),
        source_id=source_id,
        tag_only_columns=not with_data_tags,
    )


def source_a(with_data_tags: bool = False) -> ArrowTableSource:
    """Tags ``k: int16`` (non-nullable) and ``ta: int8``; many narrow data columns."""
    return _source(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "ta": pa.array([5, 5, 6], pa.int8()),
            "i8": pa.array([1, 2, 3], pa.int8()),
            "s": pa.array(["a", "b", "c"], pa.string()),
            "bn": pa.array([b"x", b"y", b"z"], pa.binary()),
            "st": pa.array(
                [{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, {"x": 3, "y": "c"}], STRUCT
            ),
            "p": _logical_column([Path("/a"), Path("/b"), Path("/c")], Path),
            "l8": pa.array([[1, 2], [3], [4, 5]], pa.list_(pa.int8())),
            "d": pa.array(
                [[{"key": "q", "value": v}] for v in (1, 2, 3)], _dict_type(pa.int16())
            ),
            "nul": pa.array([7, None, 9], pa.int16()),
        },
        tags=("k", "ta"),
        source_id="a",
        nullable=("nul", "s"),
        with_data_tags=with_data_tags,
    )


def source_mid(with_data_tags: bool = True) -> ArrowTableSource:
    """Data ``a``, tag ``k`` and data ``y``: the tag is not the first column (ITL-1205)."""
    return _source(
        {
            "a": pa.array([1.5, 2.5, 3.5], pa.float32()),
            "k": pa.array([1, 2, 3], pa.int16()),
            "y": pa.array(["p", "q", "r"], pa.string()),
        },
        tags=("k",),
        source_id="mid",
        with_data_tags=with_data_tags,
    )


def source_two(with_data_tags: bool = True) -> ArrowTableSource:
    """Tags ``k`` and ``u``, each unique per row, and data ``a`` (ITL-1205)."""
    return _source(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "u": pa.array([7, 8, 9], pa.int32()),
            "a": pa.array([1.5, 2.5, 3.5], pa.float32()),
        },
        tags=("k", "u"),
        source_id="two",
        with_data_tags=with_data_tags,
    )


def source_b(nested: bool = True, with_data_tags: bool = False) -> ArrowTableSource:
    """Tag ``k: int16``; scalar data columns, plus list columns when ``nested``."""
    columns: dict[str, Column] = {
        "k": pa.array([1, 2, 3], pa.int16()),
        "i32": pa.array([10, 20, 30], pa.int32()),
        "u8": pa.array([1, 2, 3], pa.uint8()),
        "f32": pa.array([0.5, 1.5, None], pa.float32()),
        "ls": pa.array(["p", "q", "r"], pa.large_string()),
    }
    if nested:
        columns["ll"] = pa.array([[0.5], [1.5, 2.5], []], pa.large_list(pa.float32()))
        columns["lnn"] = pa.array([[1], [2], [3]], NON_NULL_ITEMS)
    return _source(
        columns,
        tags=("k",),
        source_id="b",
        nullable=("f32",),
        with_data_tags=with_data_tags,
    )


def source_c(with_data_tags: bool = False) -> ArrowTableSource:
    """Tags ``k: int16`` and nullable ``tc: uint8``; a third input for the staggered path."""
    return _source(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "tc": pa.array([4, 4, 4], pa.uint8()),
            "i16": pa.array([100, 200, 300], pa.int16()),
            "c8": pa.array([-1, -2, None], pa.int8()),
        },
        tags=("k", "tc"),
        source_id="c",
        nullable=("tc", "c8"),
        with_data_tags=with_data_tags,
    )


def source_nullable_k() -> ArrowTableSource:
    """Tag ``k: int16``, nullable with a null; for a join against a non-nullable ``k``."""
    return _source(
        {
            "k": pa.array([1, None, 3, 4], pa.int16()),
            "kn": pa.array([1, 2, 3, 4], pa.int8()),
            "ks": pa.array(["a", "b", "c", "d"], pa.string()),
        },
        tags=("k",),
        source_id="kn",
        nullable=("k",),
    )


def source_shared_data() -> ArrowTableSource:
    """Tag ``k: int16``; data ``i32`` and ``ls`` named as ``source_b``'s, other values and types."""
    return _source(
        {
            "k": pa.array([3, 1], pa.int16()),
            "i32": pa.array([-1, -2], pa.int64()),
            "ls": pa.array([None, "x"], pa.string()),
        },
        tags=("k",),
        source_id="shared_data",
        nullable=("ls",),
    )


def source_exact(
    source_id: str, offset: int, with_data_tags: bool = False
) -> ArrowTableSource:
    """Tags ``k: date64`` (off midnight) and ``kd: decimal256``; data of both, in a
    list and in a struct (ITL-1284): the sync ``Join`` and ``SemiJoin`` used to
    move a ``date64`` to midnight and panic on ``decimal256``."""
    dates = pa.array([1, 86_400_001, 2], pa.int64()).cast(pa.date64())
    decimals = pa.array(
        [decimal.Decimal(f"{n}.{offset + n:040d}") for n in range(3)],
        pa.decimal256(76, 40),
    )
    lists = pa.LargeListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int64()), decimals)
    return _source(
        {
            "k": dates,
            "kd": pa.array(
                [decimal.Decimal(f"0.{n:040d}") for n in (1, 2, 3)],
                pa.decimal256(76, 40),
            ),
            f"date_{source_id}": pa.array(
                [1 + offset, 86_400_001 + offset, 3], pa.int64()
            ).cast(pa.date64()),
            f"dec_{source_id}": decimals,
            f"list_{source_id}": lists,
            f"struct_{source_id}": pa.StructArray.from_arrays(
                [dates, decimals], names=["a", "b"]
            ),
        },
        tags=("k", "kd"),
        source_id=source_id,
        with_data_tags=with_data_tags,
    )


def source_exact_colliding(
    source_id: str, offset: int, with_data_tags: bool = False
) -> ArrowTableSource:
    """Tags ``k: date64`` (off midnight) and ``n: int64``; data columns that two such
    sources share (``MergeJoin`` merges them) of the types Python changed (ITL-1281):
    ``time64[ns]``, ``date64`` off midnight, a float32 signaling NaN, ``decimal256``,
    a list and a struct of them; and one column of its own."""
    dates = pa.array([1, 86_400_001, 2], pa.int64()).cast(pa.date64())
    decimals = pa.array(
        [decimal.Decimal(f"{n}.{offset + n:040d}") for n in range(3)],
        pa.decimal256(76, 40),
    )
    times = pa.array([1 + offset, 1001 + offset, 2], pa.int64()).cast(pa.time64("ns"))
    return _source(
        {
            "k": dates,
            "n": pa.array([7, 8, 9], pa.int64()),
            "time": times,
            "date": pa.array([1 + offset, 86_400_001 + offset, 3], pa.int64()).cast(
                pa.date64()
            ),
            "nan": pa.array(
                [0x7F800001 + offset, 0x3F800000, 0xFFC00000], pa.uint32()
            ).view(pa.float32()),
            "dec": decimals,
            "list": pa.LargeListArray.from_arrays(
                pa.array([0, 1, 2, 3], pa.int64()), times
            ),
            "struct": pa.StructArray.from_arrays([dates, decimals], names=["a", "b"]),
            f"only_{source_id}": pa.array(
                [f"{source_id}{i}" for i in range(3)], pa.large_string()
            ),
        },
        tags=("k", "n"),
        source_id=source_id,
        with_data_tags=with_data_tags,
    )


def merge_source(
    source_id: str, offset: int, with_data_tags: bool = False
) -> ArrowTableSource:
    """A ``MergeJoin`` input; two of them collide on every data column but one."""
    only = f"only_{source_id}"
    return _source(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "x8": pa.array([offset, offset + 1, offset + 2], pa.int8()),
            "xf": pa.array([0.5 + offset, 1.5, 2.5], pa.float32()),
            "xs": pa.array([f"{source_id}{i}" for i in range(3)], pa.string()),
            "xp": _logical_column([Path(f"/{source_id}{i}") for i in range(3)], Path),
            only: pa.array([1, 2, 3], pa.uint8()),
        },
        tags=("k",),
        source_id=source_id,
        nullable=("xs",),
        with_data_tags=with_data_tags,
    )


# ── running both paths ─────────────────────────────────────────────────────


def sync_rows(op: StaticOutputOperatorPod, *sources: StreamProtocol) -> list[Row]:
    """The rows of the sync path, ``op(...)``."""
    return list(op(*sources).iter_data())


async def _run_async(
    op: StaticOutputOperatorPod,
    sources: Sequence[StreamProtocol],
    *,
    read_rows: Callable[[StreamProtocol], Awaitable[list[Row]]] | None = None,
) -> list[Row]:
    if isinstance(op, SemiJoin):
        op.validate_inputs(*sources)
    channels: list[Channel[Row]] = [Channel(buffer_size=64) for _ in sources]
    output: Channel[Row] = Channel(buffer_size=64)
    for stream, channel in zip(sources, channels):
        rows = stream.iter_data() if read_rows is None else await read_rows(stream)
        for row in rows:
            await channel.writer.send(row)
        await channel.writer.close()
    await op.async_execute(
        [channel.reader for channel in channels],
        output.writer,
        input_pipeline_hashes=[s.pipeline_hash() for s in sources],
    )
    return await output.reader.collect()


def async_rows(op: StaticOutputOperatorPod, *sources: StreamProtocol) -> list[Row]:
    """The rows of the async path, ``op.async_execute`` over channels."""
    return asyncio.run(_run_async(op, sources))


def _row_key(tag: TagProtocol) -> str:
    # The tag's Arrow values, not ``as_dict()``: a null nested in a container tag
    # (``[[1], None]``) cannot be read back to Python yet and raises (ITL-1144).
    [row] = tag.as_table().to_pylist()
    return repr(sorted(row.items()))


def _row_schema(tag: TagProtocol, data: DataProtocol) -> pa.Schema:
    """The row's Arrow schema: user and system tags, then data.

    A data-tag (ITL-1023) is one column, named among the tags and the data:
    it is listed once, among the tags.
    """
    tag_schema = tag.arrow_schema(columns={"system_tags": True})
    data_schema = data.arrow_schema()
    data_schema = pa.schema(f for f in data_schema if f.name not in tag_schema.names)
    return arrow_utils.join_arrow_schemas(tag_schema, data_schema)


def _paired(expected: list[Row], actual: list[Row]) -> list[tuple[Row, Row]]:
    """Pair each async row with the sync row that has the same user tags."""
    by_key = {_row_key(tag): (tag, data) for tag, data in expected}
    assert len(by_key) == len(expected), "test inputs must give unique tag rows"
    assert sorted(_row_key(tag) for tag, _ in actual) == sorted(by_key)
    return [((tag, data), by_key[_row_key(tag)]) for tag, data in actual]


def assert_equivalent(expected: list[Row], actual: list[Row]) -> None:
    """Assert the async rows equal the sync rows in types, order, tags and hashes."""
    context = get_default_context()
    for (tag, data), (sync_tag, sync_data) in _paired(expected, actual):
        # Arrow types AND nullability, in column order.
        assert tag.arrow_schema(columns={"system_tags": True}) == sync_tag.arrow_schema(
            columns={"system_tags": True}
        )
        assert data.arrow_schema() == sync_data.arrow_schema()
        assert list(tag.keys()) == list(sync_tag.keys())
        assert list(data.keys()) == list(sync_data.keys())
        # System tags: names, order and values.
        assert list(tag.system_tags().items()) == list(sync_tag.system_tags().items())
        # Content hashes.
        assert tag.content_hash() == sync_tag.content_hash()
        assert data.content_hash() == sync_data.content_hash()
        # Schema hashes. A zero-row table's Arrow hash commits to its schema only.
        assert context.arrow_hasher.hash_table(
            _row_schema(tag, data).empty_table()
        ) == context.arrow_hasher.hash_table(
            _row_schema(sync_tag, sync_data).empty_table()
        )
        assert context.semantic_hasher.hash_object(
            (tag.schema(all_info=True), data.schema(all_info=True))
        ) == context.semantic_hasher.hash_object(
            (sync_tag.schema(all_info=True), sync_data.schema(all_info=True))
        )


def assert_same_provenance(expected: list[Row], actual: list[Row]) -> None:
    """Assert the async rows carry the sync rows' source info, column for column."""
    for (_, data), (_, sync_data) in _paired(expected, actual):
        assert data.source_info() == sync_data.source_info()
        assert data.arrow_schema(columns={"source": True}) == sync_data.arrow_schema(
            columns={"source": True}
        )


# ── the matrix ──────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Case:
    """An operator and the sources it runs on."""

    label: str
    make_op: Callable[[], StaticOutputOperatorPod]
    make_sources: Callable[[], tuple[StreamProtocol, ...]]


def _branches(
    source: ArrowTableSource, *data: Sequence[str]
) -> tuple[StreamProtocol, ...]:
    """Branches of one source (ITL-1336): each keeps the source's data-tags and the named
    data columns."""
    tags, columns = source.keys()
    data_tags = [name for name in columns if name in tags]
    return tuple(source.select_data_columns([*data_tags, *names]) for names in data)


def _changed_branches(
    *branches: tuple[Sequence[str], dict[str, Column]],
) -> tuple[StreamProtocol, ...]:
    """Branches of ``source_a`` built by hand, some with a shared tag changed (ITL-1355).

    Each branch has the source's tags ``k`` and ``ta``, its system tags and the named
    data columns; ``changed`` replaces tag columns by name. Rejoin leaves out the rows
    of one origin row that differ in a shared column.
    """
    origin = source_a().as_table(columns={"system_tags": True})
    system_tags = [name for name in origin.column_names if name.startswith("_tag")]
    streams: list[StreamProtocol] = []
    for data, changed in branches:
        table = origin
        for name, values in changed.items():
            index = table.column_names.index(name)
            table = table.set_column(index, table.schema.field(index), values)
        streams.append(
            ArrowTableStream(
                table.select(["k", "ta", *data, *system_tags]), tag_columns=["k", "ta"]
            )
        )
    return tuple(streams)


def _float_tag_branch(values: Sequence[float], data: str) -> ArrowTableStream:
    """A branch whose shared tag ``f`` is a float, with data column ``data`` (ITL-1355)."""
    table = pa.table(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "f": pa.array(values, pa.float64()),
            data: pa.array([10, 20, 30], pa.int32()),
            "_tag_source_id::x": pa.array(["s", "s", "s"], pa.large_string()),
            "_tag_record_id::x": pa.array(["r1", "r2", "r3"], pa.large_string()),
        }
    )
    return ArrowTableStream(table, tag_columns=["k", "f"])


CASES = [
    # Rejoin leaves out rows of one origin row that differ in a shared column; equal
    # floats of different bits match (ITL-1355).
    Case(
        "rejoin_differing_tag",
        Rejoin,
        lambda: _changed_branches(
            (("i8", "s"), {}), (("l8", "nul"), {"ta": pa.array([5, 9, 6], pa.int8())})
        ),
    ),
    Case(
        "rejoin_3_differing_tags",
        Rejoin,
        lambda: _changed_branches(
            (("i8",), {}),
            (("s", "p"), {"ta": pa.array([5, 9, 6], pa.int8())}),
            (("l8",), {"k": pa.array([1, 2, 4], pa.int16())}),
        ),
    ),
    Case(
        "rejoin_equal_floats_of_different_bits",
        Rejoin,
        lambda: (
            _float_tag_branch([0.0, float("nan"), 1.5], "x"),
            _float_tag_branch([-0.0, -float("nan"), 1.5], "y"),
        ),
    ),
    # Rejoin: the branches of one source put back together (ITL-1336), over many narrow
    # types, with plain tags and with data-tags, two and three inputs.
    Case(
        "rejoin_2",
        Rejoin,
        lambda: _branches(source_a(), ("i8", "s", "bn"), ("st", "p", "l8", "d", "nul")),
    ),
    Case(
        "rejoin_3_data_tags",
        Rejoin,
        lambda: _branches(
            source_a(with_data_tags=True), ("nul", "s"), ("i8", "p"), ("st", "l8")
        ),
    ),
    Case(
        "rejoin_two_tags",
        Rejoin,
        lambda: _branches(source_two(), ("a",), ()),
    ),
    Case("join_2", Join, lambda: (source_a(), source_b())),
    Case("join_2_reversed", Join, lambda: (source_b(), source_a())),
    Case("join_3", Join, lambda: (source_a(), source_b(), source_c())),
    Case("join_3_rotated", Join, lambda: (source_c(), source_a(), source_b())),
    # A shared tag key nullable in one input only (ITL-829).
    Case("join_nullable_key", Join, lambda: (source_nullable_k(), source_b())),
    Case(
        "join_3_nullable_key",
        Join,
        lambda: (source_c(), source_nullable_k(), source_b()),
    ),
    Case(
        "merge_join_nullable_key",
        MergeJoin,
        lambda: (source_b(nested=False), source_nullable_k()),
    ),
    Case(
        "merge_join",
        MergeJoin,
        lambda: (merge_source("m", 0), merge_source("n", 10)),
    ),
    Case("semijoin", SemiJoin, lambda: (source_c(), source_b(nested=False))),
    Case("semijoin_nested", SemiJoin, lambda: (source_a(), source_b())),
    # A shared tag key nullable in one input only (ITL-829).
    Case(
        "semijoin_left_nullable_key",
        SemiJoin,
        lambda: (source_nullable_k(), source_b(nested=False)),
    ),
    Case(
        "semijoin_right_nullable_key",
        SemiJoin,
        lambda: (source_c(), source_nullable_k()),
    ),
    # A shared data column name is not a key (ITL-1088): only ``k`` decides.
    Case(
        "semijoin_shared_data_column",
        SemiJoin,
        lambda: (source_b(nested=False), source_shared_data()),
    ),
    # Values Polars changed or could not read on the sync path (ITL-1284).
    Case(
        "join_exact_values",
        Join,
        lambda: (source_exact("e", 0), source_exact("f", 5)),
    ),
    Case(
        "join_3_exact_values_data_tags",
        Join,
        lambda: (
            source_exact("e", 0, with_data_tags=True),
            source_exact("f", 5, with_data_tags=True),
            source_exact("g", 9, with_data_tags=True),
        ),
    ),
    Case(
        "semijoin_exact_values",
        SemiJoin,
        lambda: (source_exact("e", 0, with_data_tags=True), source_exact("f", 5)),
    ),
    # Values Python changed when MergeJoin and Batch built their lists (ITL-1281).
    Case(
        "merge_join_exact_values",
        MergeJoin,
        lambda: (source_exact_colliding("e", 0), source_exact_colliding("f", 5)),
    ),
    Case(
        "merge_join_exact_values_data_tags",
        MergeJoin,
        lambda: (
            source_exact_colliding("f", 5, with_data_tags=True),
            source_exact_colliding("e", 0, with_data_tags=True),
        ),
    ),
    Case(
        "batch_2_exact_values",
        lambda: Batch(batch_size=2),
        lambda: (source_exact_colliding("e", 0, with_data_tags=True),),
    ),
    Case(
        "batch_all_exact_values",
        Batch,
        lambda: (source_exact_colliding("e", 0),),
    ),
    Case("batch_2", lambda: Batch(batch_size=2), lambda: (source_a(),)),
    Case("batch_all", Batch, lambda: (source_a(),)),
    Case("group_by", lambda: GroupBy(["ta"]), lambda: (source_a(),)),
    # A bare string is one column name (ITL-1221).
    Case("group_by_bare_string", lambda: GroupBy("ta"), lambda: (source_a(),)),
    Case(
        "polars_filter",
        lambda: PolarsFilter(constraints={"ta": 5}),
        lambda: (source_a(),),
    ),
    Case("map_tags", lambda: MapTags({"ta": "tb"}), lambda: (source_a(),)),
    Case("map_data", lambda: MapData({"i8": "j8"}), lambda: (source_a(),)),
    # Tag and data columns in one call (ITL-1160); a logical column among them.
    Case(
        "map_columns",
        lambda: MapColumns({"ta": "tb", "i8": "j8", "p": "q"}),
        lambda: (source_a(),),
    ),
    Case(
        "map_columns_drop_unmapped",
        lambda: MapColumns({"k": "kk", "st": "su", "nul": "n"}, drop_unmapped=True),
        lambda: (source_a(),),
    ),
    Case(
        "select_tag_columns",
        lambda: SelectTagColumns(["k"]),
        lambda: (source_a(),),
    ),
    Case(
        "select_data_columns",
        lambda: SelectDataColumns(["i8", "st", "p"]),
        lambda: (source_a(),),
    ),
    Case("drop_tag_columns", lambda: DropTagColumns(["ta"]), lambda: (source_a(),)),
    Case(
        "drop_data_columns",
        lambda: DropDataColumns(["s", "bn"]),
        lambda: (source_a(),),
    ),
    # Tag and data columns in one call (ITL-1084).
    Case(
        "drop_columns",
        lambda: DropColumns(["ta", "s", "bn"]),
        lambda: (source_a(),),
    ),
    Case(
        "select_columns",
        lambda: SelectColumns(["k", "i8", "st", "p", "nul"]),
        lambda: (source_a(),),
    ),
    Case("index", lambda: Index("l8", 0), lambda: (source_a(),)),
    Case("pick", lambda: Pick("d", "q"), lambda: (source_a(),)),
    Case("drop_nulls", lambda: DropNulls("nul"), lambda: (source_a(),)),
    Case(
        "filter",
        lambda: Filter(Condition.of(col("nul").is_not_null(), col("k") >= 1)),
        lambda: (source_a(),),
    ),
    Case(
        "filter_many",
        # A tag, a narrow integer, a string, a struct field, a null test and membership.
        lambda: Filter(
            Condition.of(
                col("ta").is_in([5, 6]),
                col("i8") < 3,
                col("st").field("y") != "c",
                col("p").is_not_null(),
                s="a",
            )
        ),
        lambda: (source_a(),),
    ),
    Case(
        "filter_data_tags",
        lambda: Filter(Condition.of(col("k") > 1)),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "drop_nulls_many",
        # A nullable column with a null, one without, a tag, a non-nullable list.
        lambda: DropNulls(["nul", "s", "ta", "l8"]),
        lambda: (source_a(),),
    ),
    # No names: every tag and data column, among them struct, logical and list ones.
    Case("drop_nulls_all", lambda: DropNulls(), lambda: (source_a(),)),
    # Data-tags (ITL-1023): every tag of these sources is also data.
    Case(
        "ref_join_2",
        Join,
        lambda: (source_a(with_data_tags=True), source_b(with_data_tags=True)),
    ),
    Case(
        "ref_join_2_plain_left",
        Join,
        lambda: (source_a(), source_b(with_data_tags=True)),
    ),
    Case(
        "ref_join_2_plain_right",
        Join,
        lambda: (source_a(with_data_tags=True), source_b()),
    ),
    Case(
        "ref_join_3",
        Join,
        lambda: (
            source_a(with_data_tags=True),
            source_b(with_data_tags=True),
            source_c(with_data_tags=True),
        ),
    ),
    Case(
        # Two key-only inputs with data-tags tie on pipeline hash (ITL-1017).
        "ref_join_3_tied",
        Join,
        lambda: (
            _source(
                {"k": pa.array([1, 2, 3], pa.int16())}, ("k",), "p", with_data_tags=True
            ),
            source_b(with_data_tags=True),
            _source(
                {"k": pa.array([1, 2, 3], pa.int16())}, ("k",), "q", with_data_tags=True
            ),
        ),
    ),
    Case(
        "ref_join_4_three_tied",
        Join,
        lambda: (
            *(
                _source(
                    {
                        "k": pa.array([1, 2, 3], pa.int16()),
                        "g": pa.array(["x", "y", "x"], pa.large_string()),
                    },
                    ("k", "g"),
                    name,
                    with_data_tags=True,
                )
                for name in ("p", "q", "r")
            ),
            source_b(with_data_tags=True),
        ),
    ),
    Case(
        # The group key's merged token, merged again by the join (ITL-1017).
        "ref_join_after_group_by",
        Join,
        lambda: (
            GroupBy(["k"])(source_a(with_data_tags=True)),
            source_b(with_data_tags=True),
        ),
    ),
    Case(
        # A data-tag key T on one side and T | None on the other (ITL-829).
        "ref_join_key_nullability",
        Join,
        lambda: (
            source_b(with_data_tags=True),
            _source(
                {
                    "k": pa.array([1, None, 3], pa.int16()),
                    "kn": pa.array([7, 8, 9], pa.int32()),
                },
                ("k",),
                "n",
                nullable=("k",),
                with_data_tags=True,
            ),
        ),
    ),
    # MergeJoin on data-tags (ITL-1194): one merged scalar column for a tag
    # a data-tag in both inputs; the other colliding columns merged into lists.
    Case(
        "ref_merge_join_2",
        MergeJoin,
        lambda: (
            merge_source("m", 0, with_data_tags=True),
            merge_source("n", 10, with_data_tags=True),
        ),
    ),
    Case(
        "ref_merge_join_plain_left",
        MergeJoin,
        lambda: (merge_source("m", 0), merge_source("n", 10, with_data_tags=True)),
    ),
    Case(
        "ref_merge_join_plain_right",
        MergeJoin,
        lambda: (merge_source("m", 0, with_data_tags=True), merge_source("n", 10)),
    ),
    Case(
        # ``tc`` is a data-tag on one input and absent from the other.
        "ref_merge_join_absent",
        MergeJoin,
        lambda: (
            source_c(with_data_tags=True),
            merge_source("n", 10, with_data_tags=True),
        ),
    ),
    Case(
        # A data-tag key T on one side and T | None on the other (ITL-829).
        "ref_merge_join_key_nullability",
        MergeJoin,
        lambda: (
            merge_source("m", 0, with_data_tags=True),
            _source(
                {
                    "k": pa.array([1, None, 3], pa.int16()),
                    "x8": pa.array([7, 8, 9], pa.int8()),
                },
                ("k",),
                "n",
                nullable=("k",),
                with_data_tags=True,
            ),
        ),
    ),
    Case(
        "ref_semijoin",
        SemiJoin,
        lambda: (source_a(with_data_tags=True), source_b(with_data_tags=True)),
    ),
    Case(
        "ref_group_by_key",
        lambda: GroupBy(["ta"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    # Batch keeps every tag list-valued; a data-tag is the same list in both
    # roles and stays a data-tag (ITL-1017).
    Case(
        "ref_batch_2",
        lambda: Batch(batch_size=2),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_batch_2_drop_partial",
        lambda: Batch(batch_size=2, drop_partial_batch=True),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case("ref_batch_all", Batch, lambda: (source_a(with_data_tags=True),)),
    Case(
        # The group key's merged tokens are listed, one per member: nothing new is folded.
        "ref_batch_after_group_by",
        lambda: Batch(batch_size=2),
        lambda: (GroupBy(["k"])(source_a(with_data_tags=True)),),
    ),
    Case(
        "ref_polars_filter",
        lambda: PolarsFilter(constraints={"ta": 5}),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_select_data_columns",
        lambda: SelectDataColumns(["i8", "ta"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_drop_tag_columns",
        lambda: DropTagColumns(["ta"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    # Not selecting a data-tag removes its tag role only (ITL-1195).
    Case(
        "ref_select_tag_columns",
        lambda: SelectTagColumns(["k"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_drop_data_columns",
        lambda: DropDataColumns(["k"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    # A data-tag named or not named is kept or removed in both roles (ITL-1022).
    Case(
        "ref_select_columns",
        lambda: SelectColumns(["k", "i8", "st"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_drop_columns",
        lambda: DropColumns(["ta", "s"]),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_index",
        lambda: Index("l8", 0, out="first"),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_drop_nulls_all",
        lambda: DropNulls(),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_map_tags",
        lambda: MapTags({"ta": "tb"}),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_map_tags_tag_only",
        lambda: MapTags({"ta": "tb"}, tag_only=True),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case(
        "ref_map_data",
        lambda: MapData({"ta": "tb"}),
        lambda: (source_a(with_data_tags=True),),
    ),
    # TagBy gives data columns the tag role, as data-tags (ITL-1175).
    Case("tag_by", lambda: TagBy(["i8", "bn"]), lambda: (source_a(),)),
    Case("tag_by_reversed", lambda: TagBy(["bn", "i8"]), lambda: (source_a(),)),
    Case("tag_by_b", lambda: TagBy(["u8", "ls"]), lambda: (source_b(),)),
    Case("ref_tag_by", lambda: TagBy("i8"), lambda: (source_a(with_data_tags=True),)),
    # A data-tag that is not the table's first column (ITL-1205): the barrier
    # path rebuilds its input from rows, data-tags first; the sync path agrees.
    Case(
        "ref_mid_polars_filter",
        lambda: PolarsFilter(constraints={"k": 2}),
        lambda: (source_mid(),),
    ),
    Case("ref_mid_tag_by", lambda: TagBy("y"), lambda: (source_mid(),)),
    Case("ref_mid_drop_nulls", lambda: DropNulls(), lambda: (source_mid(),)),
    # A data-tag that loses its tag role moves behind the remaining data-tags:
    # the async path puts every row's data-tags first, as the sync path does
    # (ITL-1205; CodeRabbit on PR #342).
    Case(
        "ref_drop_first_tag_columns",
        lambda: DropTagColumns(["k"]),
        lambda: (source_two(),),
    ),
    Case(
        "ref_select_second_tag_columns",
        lambda: SelectTagColumns(["u"]),
        lambda: (source_two(),),
    ),
    Case(
        "ref_map_tags_drop_unmapped",
        lambda: MapTags({"u": "uu"}, drop_unmapped=True),
        lambda: (source_two(),),
    ),
    Case(
        "ref_map_data_first",
        lambda: MapData({"k": "kk"}),
        lambda: (source_two(),),
    ),
    # Downstream of a demoted data-tag: a join and a group on the remaining one.
    Case(
        "ref_join_after_demoted",
        Join,
        lambda: (DropTagColumns(["u"])(source_two()), source_b(with_data_tags=True)),
    ),
    Case(
        "ref_group_by_after_demoted",
        lambda: GroupBy(["u"]),
        lambda: (DropTagColumns(["k"])(source_two()),),
    ),
    # AddTags keeps the input's data-tags; the new tags are plain (ITL-1196).
    Case(
        "ref_add_tags",
        lambda: AddTags({"cohort": "A", "run": 3}),
        lambda: (source_a(with_data_tags=True),),
    ),
    Case("ref_mid_add_tags", lambda: AddTags({"cohort": "A"}), lambda: (source_mid(),)),
    # Every accepted value type, after the input's two tags (ITL-1196).
    Case(
        "add_tags",
        lambda: AddTags(
            {"cohort": "A", "run": 3, "ok": True, "w": 1.5, "raw": b"\x01"}
        ),
        lambda: (source_a(),),
    ),
]
CASE = pytest.mark.parametrize("case", CASES, ids=[c.label for c in CASES])


@CASE
def test_async_rows_equal_sync_rows(case: Case) -> None:
    """The async path yields the sync path's types, order, system tags and hashes."""
    sources = case.make_sources()
    assert_equivalent(
        sync_rows(case.make_op(), *sources), async_rows(case.make_op(), *sources)
    )


@pytest.mark.parametrize("operator", ["pick", "index"])
@pytest.mark.parametrize("reverse_columns", [False, True])
def test_projection_miss_has_the_same_policy_on_both_paths(
    operator: str, reverse_columns: bool
) -> None:
    """A miss raises by default, and explicit dropping preserves the other rows."""
    columns = {
        "k": pa.array([1, 2, 3], pa.int16()),
        "ta": pa.array([5, 5, 6], pa.int8()),
        "d": pa.array(
            [
                [{"key": "q", "value": 10}, {"key": "r", "value": 11}],
                [{"key": "r", "value": 20}],
                [{"key": "r", "value": 31}, {"key": "q", "value": 30}],
            ],
            _dict_type(pa.int16()),
        ),
        "l8": pa.array([[1, 10], [2], [3, 30]], pa.list_(pa.int8())),
    }
    tags = ("k", "ta")
    if reverse_columns:
        columns = dict(reversed(columns.items()))
        tags = tags[::-1]
    source = _source(columns, tags, "projection-miss")
    if operator == "pick":
        default = Pick("d", "q")
        drop = Pick("d", "q", fail_on_miss=False)
        target = "d"
        message = "Pick: key 'q' not found in column 'd'"
    else:
        default = Index("l8", 1)
        drop = Index("l8", 1, fail_on_miss=False)
        target = "l8"
        message = "Index: index 1 out of bounds for column 'l8'"

    with pytest.raises(InputValidationError, match=message) as sync_error:
        _ = sync_rows(default, source)
    with pytest.raises(InputValidationError, match=message) as async_error:
        _ = async_rows(default, source)
    assert str(sync_error.value) == str(async_error.value)

    expected = sync_rows(drop, source)
    assert [(tag["k"], data[target]) for tag, data in expected] == [(1, 10), (3, 30)]
    assert_equivalent(expected, async_rows(drop, source))

    empty = no_rows(source)
    for op in (default, drop):
        assert sync_rows(op, empty) == async_rows(op, empty) == []


@pytest.mark.parametrize("reverse_columns", [False, True])
@pytest.mark.parametrize("metadata", ["none", "same", "different"])
def test_tied_join_table_keeps_declared_identifier_fields(
    reverse_columns: bool,
    metadata: str,
) -> None:
    """Keep table identifier flags and infer tied identifiers when reading rows."""
    source_id = "_tag_source_id::seed"
    record_id = "_tag_record_id::seed"
    schema = pa.schema(
        [
            pa.field("k", pa.int64(), False),
            pa.field("g", pa.large_string(), False),
            pa.field(source_id, pa.large_string(), False),
            pa.field(record_id, pa.large_string(), True),
        ]
    )
    inputs = []
    empty_inputs = []
    for source, records in (("a", ["p", "q"]), ("b", ["r", "t"]), ("c", ["s", "u"])):
        field_metadata: dict[bytes | str, bytes | str] | None = (
            None
            if metadata == "none"
            else {b"owner": b"a" if metadata == "same" else source.encode()}
        )
        fields = pa.schema(
            [
                field.with_metadata(field_metadata)
                if field_metadata is not None and field.name in (source_id, record_id)
                else field
                for field in schema
            ]
        )
        table = pa.Table.from_pylist(
            [
                {"k": i, "g": group, source_id: source, record_id: record}
                for i, (group, record) in enumerate(
                    zip(("x", "y"), records, strict=True)
                )
            ],
            schema=fields,
        )
        if reverse_columns:
            table = table.select(list(reversed(schema.names)))
        inputs.append(
            ArrowTableStream(table, tag_columns=("k", "g"), data_tags=("k", "g"))
        )
        empty_inputs.append(
            ArrowTableStream(
                table.slice(0, 0), tag_columns=("k", "g"), data_tags=("k", "g")
            )
        )
    assert len({stream.pipeline_hash() for stream in inputs}) == 1
    columns = {"system_tags": True}
    for positions in itertools.permutations(range(len(inputs))):
        ordered = [inputs[i] for i in positions]
        empty = [empty_inputs[i] for i in positions]
        join = Join()
        stream = join(*ordered)
        table = stream.as_table(columns=columns)
        empty_table = join(*empty).as_table(columns=columns)
        assert empty_table.num_rows == 0
        assert empty_table.schema.equals(table.schema, check_metadata=True)
        tags, _ = join.output_schema(*ordered, columns=columns)
        tag_names = [name for name in tags if name.startswith("_tag_")]
        assert len(tag_names) == 6
        for name in tag_names:
            field = table.schema.field(name)
            assert field.metadata is None
            assert field.nullable == name.startswith(record_id)
            assert tags[name] == (str | None if field.nullable else str)
        for rows in (list(stream.iter_data()), async_rows(join, *ordered)):
            assert len(rows) == table.num_rows == 2
            for tag, data in rows:
                tag_table = tag.as_table(columns=columns)
                for field in tag_table.schema:
                    if field.name.startswith(record_id):
                        assert field.nullable == (tag_table[field.name].null_count > 0)
                        assert field.metadata is None
                    else:
                        assert field.equals(
                            table.schema.field(field.name), check_metadata=True
                        )
                data_table = data.as_table()
                assert data_table.schema.equals(
                    table.select(data_table.column_names).schema, check_metadata=True
                )


def _tied_join_inputs(
    arity: int,
    *,
    distinct_revisions: bool = False,
) -> list[ArrowTableStream]:
    """Build equal-pipeline inputs with distinct identifiers and optional revision values."""
    names = ["k", "_tag_source_id", "_tag_record_id", "_tag_rev"]
    schema = pa.schema(
        [pa.field("k", pa.int64(), nullable=False)]
        + [pa.field(name, pa.large_string(), nullable=False) for name in names[1:]]
    )
    inputs = []
    pairs = (
        ("az", "record-a"),
        ("z", "record-z"),
        ("zzzz", "record-last"),
        ("z", "record-b"),
    )
    for index, (source_id, record_id) in enumerate(pairs[:arity]):
        key = 1
        revision = f"revision-{index}" if distinct_revisions else "shared"
        table = pa.Table.from_pylist(
            [dict(zip(names, (key, source_id, record_id, revision), strict=True))],
            schema=schema,
        )
        inputs.append(ArrowTableStream(table, tag_columns=["k"], data_tags=["k"]))
    assert len({stream.pipeline_hash() for stream in inputs}) == 1
    return inputs


async def _projection_rows(stream: StreamProtocol) -> list[Row]:
    """Run the projection tree over row channels before feeding the Join."""
    if not stream.upstreams:
        return list(stream.iter_data())
    op = stream.producer
    assert isinstance(op, StaticOutputOperatorPod)
    return await _run_async(op, stream.upstreams, read_rows=_projection_rows)


async def _projection_batch_input(stream: StreamProtocol) -> RecordBatchInput:
    """Run the projection tree over batch channels before feeding the Join."""
    if not stream.upstreams:
        return stream.open_channel()
    op = stream.producer
    assert isinstance(op, StaticOutputOperatorPod)
    output = OutputChannel(stream)
    inputs = [await _projection_batch_input(upstream) for upstream in stream.upstreams]
    await op.async_execute_batches(inputs, output)
    return output.open_reader()


async def _projection_batches(stream: StreamProtocol) -> list[pa.RecordBatch]:
    """Read the batches emitted by the projection tree."""
    return await (await _projection_batch_input(stream)).collect()


def _tied_join_outputs(
    mode: str,
    join: Join,
    inputs: Sequence[StreamProtocol],
    *,
    projected: bool = False,
) -> tuple[pa.Table, list[Row]]:
    """Return the system-tag view and rows for a tied Join.

    Sync uses the Join table, rows uses the async row tags, and batches uses
    the emitted Arrow fields in Join's column order.
    """
    columns = {"system_tags": True}
    if mode == "rows":
        rows = (
            asyncio.run(_run_async(join, inputs, read_rows=_projection_rows))
            if projected
            else async_rows(join, *inputs)
        )
        return (
            pa.concat_tables([tag.as_table(columns=columns) for tag, _ in rows])
            if rows
            else pa.table({})
        ), rows
    if mode == "sync":
        stream = join(*inputs)
        return stream.as_table(columns=columns), list(stream.iter_data())
    kernel = StreamingJoin(join, inputs)
    batches = [
        result
        for i, operand in enumerate(inputs)
        for packet in (
            asyncio.run(_projection_batches(operand))
            if projected
            else operand.as_table(columns=TRANSPORT_COLUMNS).to_batches()
        )
        for result in kernel.push(i, packet)
    ]
    batches.extend(result for i in range(len(inputs)) for result in kernel.close(i))
    if not batches:
        return kernel.zero_row_result.as_table(columns=columns), []
    table = pa.Table.from_batches(batches)
    # The kernel returns Arrow batches. Use Join's row reader to calculate the
    # entry IDs corresponding to those tables, and check the emitted fields as-is.
    tag_schema, data_schema = join.output_schema(*inputs)
    stream = join._join_result_stream(  # pyright: ignore[reportPrivateUsage]  # match the Join stream row reader
        table,
        inputs,
        tag_columns=tuple(tag_schema),
        data_tags=tuple(tag_schema.keys() & data_schema.keys()),
    )
    layout = stream.as_table(columns=columns).column_names
    return table.select(layout), list(stream.iter_data())


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("distinct_custom_types", [False, True])
def test_tied_raw_non_hex_pair_keeps_main_order(
    mode: str, reverse: bool, distinct_custom_types: bool
) -> None:
    """Raw qualified pairs keep the historical source-first order and row ID."""
    from orcapod.core.streams import ArrowTableStream

    source_name = "_tag_source_id::origin"
    record_name = "_tag_record_id::origin"
    schema = pa.schema(
        [
            pa.field("k", pa.int64(), nullable=False),
            pa.field("l", pa.int64(), nullable=False),
            pa.field(source_name, pa.large_string(), nullable=False),
            pa.field(record_name, pa.large_string(), nullable=False),
        ]
    )
    inputs = []
    for source, record, kind in (
        ("z", "A", pa.string_view()),
        ("az", "Z", pa.large_string()),
    ):
        operand = pa.Table.from_pylist(
            [{"k": 1, "l": 2, source_name: source, record_name: record}], schema
        )
        if distinct_custom_types:
            operand = operand.append_column(
                pa.field("_tag_revision", kind, nullable=False),
                pa.array([source], type=kind),
            )
        inputs.append(
            ArrowTableStream(operand, tag_columns=["k", "l"], data_tags=["k", "l"])
        )
    assert inputs[0].pipeline_hash() == inputs[1].pipeline_hash()
    table, rows = _tied_join_outputs(mode, Join(), inputs[::-1] if reverse else inputs)
    suffix = inputs[0].pipeline_hash().to_hex()
    assert table[f"{source_name}::{suffix}:0"].to_pylist() == ["az"]
    assert table[f"{record_name}::{suffix}:0"].to_pylist() == ["Z"]
    if distinct_custom_types:
        first = "az" if reverse else "z"
        assert table[f"_tag_revision::{suffix}:0"].to_pylist() == [first]
        return
    [(tag, data)] = rows
    assert entry_id(get_default_arrow_hasher(), tag, data).to_string() == (
        "arrow_v1:0000027982a03fd039cbe052a0cf2b9d459a8022546dca2d4e3e45eed7a703b0a4edfb"
    )


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("digest", ["0" * 64, "alias"])
def test_tied_provenance_lookalikes_keep_main_order(
    mode: str, reverse: bool, digest: str
) -> None:
    """Two candidate ID pairs leave legacy per-path sorting in effect."""
    source_name, record_name = f"source_id::{digest}", f"record_id::{digest}"
    inputs, _ = tied_join_custom_id_sources(
        (source_name, record_name, "revision"),
        same_source=False,
        projection="reviewer_select_data",
    )
    table, _ = _tied_join_outputs(
        mode, Join(), inputs[::-1] if reverse else inputs, projected=True
    )
    suffix = inputs[0].pipeline_hash().to_hex()
    for name in (source_name, record_name):
        assert table[f"_tag_{name}::{suffix}:0"].to_pylist() == ["custom-a"] * 2
    revision = "custom-a" if reverse else "custom-z"
    assert table[f"_tag_revision::{suffix}:0"].to_pylist() == [revision] * 2


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
def test_non_tied_join_keeps_aggregated_custom_tag_name(
    mode: str, reverse: bool
) -> None:
    """A Batch or GroupBy suffix is preserved by a non-tied Join."""
    custom = pa.Table.from_pylist(
        [
            {"k": 1, "l": 2, "source_id": "old"},
            {"k": 1, "l": 3, "source_id": "new"},
        ],
        schema=pa.schema(
            [
                pa.field("k", pa.int64(), nullable=False),
                pa.field("l", pa.int64(), nullable=False),
                pa.field("source_id", pa.large_string(), nullable=False),
            ]
        ),
    )
    left = ArrowTableSource(
        custom,
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="test",
        system_tag_columns=["source_id"],
    )
    grouped_partner = ArrowTableSource(
        pa.table({"k": [1, 2], "p": [7, 8]}),
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="az",
    )
    batched_partner = ArrowTableSource(
        pa.table({"q": [1], "p": [7]}),
        tag_columns=["q"],
        tag_only_columns=True,
        source_id="az",
    )
    for aggregate, partner in (
        (GroupBy(by=["k"])(left), grouped_partner),
        (Batch(batch_size=2)(left), batched_partner),
    ):
        assert aggregate.pipeline_hash() != partner.pipeline_hash()
        inputs = [aggregate, partner]
        order = inputs[::-1] if reverse else inputs
        table, rows = _tied_join_outputs(mode, Join(), order)
        digest = aggregate.pipeline_hash().to_hex()
        position = int(partner.pipeline_hash().to_hex() < digest)
        custom_name = f"_tag_source_id::{left.pipeline_hash().to_hex()}"
        assert table[f"{custom_name}::{digest}:{position}"].to_pylist() == (
            aggregate.as_table(columns={"system_tags": True})[custom_name].to_pylist()
        )
        if partner is grouped_partner:
            [(tag, data)] = rows
            assert entry_id(get_default_arrow_hasher(), tag, data).to_string() == (
                "arrow_v1:0000027acadf7eaa938eec97199feb101dd535c80e5d3039e835275f994dd80a60f550"
            )


@pytest.mark.parametrize("projection", TIED_JOIN_PROJECTIONS)
@pytest.mark.parametrize("reverse", [False, True])
def test_projected_tied_provenance_bundles_agree(
    projection: str, reverse: bool
) -> None:
    """Select, drop and map preserve a generated pair on all three paths."""
    inputs, expected = tied_join_custom_id_sources(
        (), same_source=False, projection=projection
    )
    join = Join()
    order = inputs[::-1] if reverse else inputs
    table, baseline = _tied_join_outputs("sync", join, order)
    assert table.select(list(expected[0])).sort_by("k").to_pylist() == expected
    for mode in ("rows", "batches"):
        actual, rows = _tied_join_outputs(mode, join, order, projected=True)
        assert actual.sort_by("k").equals(table.sort_by("k"), check_metadata=True)
        assert_equivalent(baseline, rows)
        assert_same_provenance(baseline, rows)
        hasher = get_default_arrow_hasher()
        assert {entry_id(hasher, tag, data) for tag, data in rows} == {
            entry_id(hasher, tag, data) for tag, data in baseline
        }


def _custom_tag_tie_snapshot(mode: str) -> str:
    """Fingerprint the historical positions, field declarations and entry IDs."""
    hasher = get_default_arrow_hasher()
    digest = sha256()
    for names, same_source in CUSTOM_ID_TAG_CASES:
        for projection in (None, *TIED_JOIN_PROJECTIONS):
            for project_both in (True,) if projection is None else (True, False):
                inputs, _ = tied_join_custom_id_sources(
                    names,
                    same_source=same_source,
                    projection=projection,
                    project_both=project_both,
                )
                for order in (inputs, inputs[::-1]):
                    table, rows = _tied_join_outputs(
                        mode, Join(), order, projected=True
                    )
                    digest.update(_ipc_bytes(table.sort_by("k")))
                    for tag, data in sorted(
                        rows, key=lambda row: cast(int, row[0].as_dict()["k"])
                    ):
                        digest.update(entry_id(hasher, tag, data).to_prefixed_digest())
    return digest.hexdigest()


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("sync", "60149105c8bab17b2802884eb941dda8258d94676304fc83d814a05650651779"),
        ("rows", "050a5e7ec8b0b8c0185c953df087a13852bc2b60f07add2d0176ca37f344ea93"),
        ("batches", "60149105c8bab17b2802884eb941dda8258d94676304fc83d814a05650651779"),
    ],
)
def test_tied_custom_id_tags_keep_main_behavior(mode: str, expected: str) -> None:
    """Pin current main's handling of custom tags across projections and orders."""
    assert _custom_tag_tie_snapshot(mode) == expected


def _symmetric_tie_snapshot(arity: int, mode: str) -> tuple[str, ...]:
    """Digest the Arrow IPC tables and collect the entry IDs in permutation order."""
    hasher = get_default_arrow_hasher()
    snapshot = []
    for order in itertools.permutations(_tied_join_inputs(arity)):
        table, rows = _tied_join_outputs(mode, Join(), order)
        output = pa.BufferOutputStream()
        with pa.ipc.new_stream(output, table.schema) as writer:
            writer.write_table(table.combine_chunks())
        snapshot.append(sha256(output.getvalue().to_pybytes()).hexdigest())
        snapshot.extend(entry_id(hasher, tag, data).to_string() for tag, data in rows)
    return tuple(snapshot)


# Captured from origin/main at 37f78431, where all permutations and modes agree.
@pytest.mark.parametrize(
    ("arity", "table_digest", "expected_entry_id"),
    [
        (
            2,
            "da59e70321d0172c50fe3e828b4a1889ce7bab343e24e1c288405a43056b061e",
            "arrow_v1:0000029a37059d124668f54cd4a141a99266d84c5ba57f4007947f0ac0bee1e88eadbf",
        ),
        (
            3,
            "c0745b28e9bfcb112a8ef786e01e9188de67c1f8c9bd15c9dc633dc6ce031bb4",
            "arrow_v1:000002b259085d031998a9850c2a998f2e41a76e931410be81f8b1f5198dd1416d5170",
        ),
        (
            4,
            "e1f1b75a17ac2d9006a7c3bf606050703a8216db58901cb0e515c3da84e90f4a",
            "arrow_v1:00000278a840e460fa1d24285bfec361a11ac9a3efc5d0ddea290a6683cdaec5c119fc",
        ),
    ],
)
@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
def test_symmetric_tied_join_matches_main(
    arity: int, mode: str, table_digest: str, expected_entry_id: str
) -> None:
    """Pin the table and entry IDs for every symmetric input permutation."""
    assert _symmetric_tie_snapshot(arity, mode) == (
        table_digest,
        expected_entry_id,
    ) * math.factorial(arity)


@pytest.mark.parametrize("arity", [2, 3, 4])
def test_standalone_tied_join_keeps_custom_tags_with_ids(arity: int) -> None:
    """Keep each revision value paired with the identifiers from its input."""
    inputs = _tied_join_inputs(arity, distinct_revisions=True)
    suffix = inputs[0].pipeline_hash().to_hex()
    expected = {}
    names = ("_tag_source_id", "_tag_record_id", "_tag_rev")
    bundles = [
        tuple(table[name][0].as_py() for name in names)
        for table in (
            stream.as_table(columns={"system_tags": True}) for stream in inputs
        )
    ]
    for position, values in enumerate(sorted(bundles)):
        for name, value in zip(names, values, strict=True):
            expected[f"{name}::{suffix}:{position}"] = value

    for order in itertools.permutations(inputs):
        [(tag, _)] = async_rows(Join(), *order)
        assert tag.system_tags() == expected


def _tied_declaration_inputs(arity: int, variant: str) -> list[StreamProtocol]:
    """Vary the declaration or values of the tied Join's custom revision tag.

    Nullable changes the first field's nullability, owner and extension add
    their respective metadata keys, and distinct varies the values. Source
    uses a nominated ArrowTableSource tag with a required string field and data-tag k.
    """
    if variant == "source":
        ids = ("az", "z", "zz", "zzz")[:arity]
        schema = pa.schema(
            [
                pa.field("k", pa.int64(), False),
                pa.field("rev", pa.large_string(), False),
            ]
        )
        sources: list[StreamProtocol] = [
            ArrowTableSource(
                pa.Table.from_pylist([{"k": 1, "rev": f"rev-{source_id}"}], schema),
                tag_columns=["k"],
                system_tag_columns=["rev"],
                source_id=source_id,
            )
            for source_id in ids
        ]
        for source in sources:
            assert source.keys() == (("k",), ("k",))
        return sources
    inputs: list[StreamProtocol] = []
    for position in range(arity):
        metadata_key = {
            "owner": b"owner",
            "extension": b"ARROW:extension:name",
        }.get(variant)
        schema = pa.schema(
            [
                pa.field("k", pa.int64(), nullable=False),
                pa.field("_tag_source_id", pa.large_string(), nullable=False),
                pa.field("_tag_record_id", pa.large_string(), nullable=False),
                pa.field(
                    "_tag_rev",
                    pa.large_string(),
                    nullable=variant == "nullable" and position == 0,
                    metadata={metadata_key: str(position).encode()}
                    if metadata_key
                    else None,
                ),
            ]
        )
        ids = ("a", "z") if arity == 2 else ("a", "b", "c", "z")[:arity]
        source_ids = [ids[position], ids[arity - position - 1]]
        table = pa.Table.from_pydict(
            {
                "k": [0, 1],
                "_tag_source_id": source_ids,
                "_tag_record_id": [f"record-{source_id}" for source_id in source_ids],
                "_tag_rev": [str(position)] * 2
                if variant == "distinct"
                else ["same"] * 2,
            },
            schema=schema,
        )
        inputs.append(ArrowTableStream(table, tag_columns=["k"], data_tags=["k"]))
    assert len({stream.pipeline_hash() for stream in inputs}) == 1
    return inputs


def _ipc_bytes(table: pa.Table) -> bytes:
    """Serialize a table with rebuilt buffers for a stable snapshot."""
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(pa.Table.from_pylist(table.to_pylist(), schema=table.schema))
    return output.getvalue().to_pybytes()


def _tied_declaration_snapshot(arity: int, variant: str, mode: str) -> str:
    """Digest all tables, row declarations, and entry IDs in permutation order."""
    hasher = get_default_arrow_hasher()
    snapshot = sha256()
    columns = {"system_tags": True}
    for order in itertools.permutations(_tied_declaration_inputs(arity, variant)):
        table, rows = _tied_join_outputs(mode, Join(), order)
        snapshot.update(_ipc_bytes(table.sort_by("k")))
        for tag, data in sorted(rows, key=lambda row: cast(int, row[0].as_dict()["k"])):
            snapshot.update(_ipc_bytes(tag.as_table(columns=columns)))
            snapshot.update(entry_id(hasher, tag, data).to_string().encode())
    return snapshot.hexdigest()


# Captured from origin/main at 37f78431. Normalize IPC array buffers before
# hashing so representation details such as buffer padding cannot affect this.
@pytest.mark.parametrize(
    ("arity", "mode", "expected"),
    [
        (2, "sync", "280a42832ee7f60b55ad196d02b9cfaf1e2c85d7d0503db828ab303ebb1320c0"),
        (2, "rows", "9314587b25beec1a7584b1d1591aba5897a4f0d31e6a281582160153931764a2"),
        (
            2,
            "batches",
            "26d1cbeaa025d775dedb3f0d961c40d15cd958c7684d9c616d1ceced779545dd",
        ),
        (3, "sync", "cd68e71f26e095b30152cf7957d282c6aa5d136e0975098c327566e75e83f87b"),
        (3, "rows", "f0845a9b6838c6fe841f070cdf2c488395132e8da736e5356c73e7fa64997ee2"),
        (
            3,
            "batches",
            "033fe0d17906706f270dac8d17123d4f97e88b661fe7c2c0f692e3fdd087e0b8",
        ),
        (4, "sync", "fb5f218d39d728d6f2f5d30baa0858ae72964208b0a66c99d6886d94ba90b5ae"),
        (4, "rows", "a5c00b4f0b7b1e63c687bb0f08cf4a6adfddf652aebf5534773b0f1dc5869454"),
        (
            4,
            "batches",
            "2e1e2be35f60e429a95c62526db88cdee44912e1d65fe5b1afd825d4132e5c56",
        ),
    ],
)
def test_tied_join_declarations_and_entry_ids_match_main(
    arity: int, mode: str, expected: str
) -> None:
    """Pin main's per-mode table and row declarations and entry IDs."""
    fingerprints = [
        _tied_declaration_snapshot(arity, variant, mode)
        for variant in ("nullable", "extension", "owner", "distinct", "source")
    ]
    assert sha256("".join(fingerprints).encode()).hexdigest() == expected


@pytest.mark.parametrize("variant", ["nullable", "extension", "owner"])
@pytest.mark.parametrize("mode", ["run", "sync", "async"])
def test_tied_join_direct_log_matches_main(variant: str, mode: str) -> None:
    """Pin the stored system-tag fields and entry IDs of all direct LOG routes."""
    operands = _tied_declaration_inputs(2, variant)
    store = InMemoryArrowDatabase()
    node = OperatorJobNode(
        Join(), operands, pipeline_database=store, cache_mode=CacheMode.LOG
    )

    async def run() -> list[Row]:
        """Execute the node over row channels and collect its output."""
        channels: list[Channel[Row]] = [Channel(buffer_size=8) for _ in operands]
        output: Channel[Row] = Channel(buffer_size=8)
        for stream, channel in zip(operands, channels, strict=True):
            for row in stream.iter_data():
                await channel.writer.send(row)
            await channel.writer.close()
        await node.async_execute(
            [channel.reader for channel in channels], output.writer
        )
        return await output.reader.collect()

    if mode == "run":
        node.run()
        rows = list(node.iter_data())
    elif mode == "sync":
        rows = list(node.execute(*operands).iter_data())
    else:
        rows = asyncio.run(run())
    columns = {"system_tags": True}
    hasher = get_default_arrow_hasher()
    ids = [entry_id(hasher, tag, data) for tag, data in rows]
    assert sorted(digest.to_string() for digest in ids) == [
        "arrow_v1:00000237bf6d56a4fbd90a304813372028248268b9561e94a279986a92d83506c6b1d6",
        "arrow_v1:0000023c89fc6badf559f658c77af9ee84b5a1d3644995eb9a6c24d0b9e0193e958ce1",
    ]
    store.flush()
    (path,) = store.list_table_paths()
    stored = store.get_all_records(path, record_id_column="_record_hash")
    assert stored is not None
    assert sorted(cast(list[bytes], stored[ENTRY_ID_COL].to_pylist())) == sorted(
        digest.to_prefixed_digest() for digest in ids
    )
    for tag, _ in rows:
        for field in tag.as_table(columns=columns).schema:
            if field.name.startswith("_tag_"):
                assert stored.schema.field(field.name).equals(
                    field, check_metadata=True
                )


@pytest.mark.parametrize("arity", [2, 3, 4])
@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
def test_tied_join_with_asymmetric_empty_input_matches_main(
    arity: int, mode: str
) -> None:
    """Keep the zero-row layout when a tied input omits its identifier pair."""
    inputs = _tied_join_inputs(arity)
    columns = {"system_tags": True}
    empty_table = (
        inputs[-1]
        .as_table(columns=columns)
        .drop(["_tag_source_id", "_tag_record_id"])
        .slice(0, 0)
    )
    inputs[-1] = ArrowTableStream(empty_table, tag_columns=["k"], data_tags=["k"])
    for order in itertools.permutations(inputs):
        join = Join()
        tags, _ = join.output_schema(*order, columns=columns)
        for prefix in ("_tag_source_id", "_tag_record_id"):
            assert sum(name.startswith(prefix) for name in tags) == arity - 1
        table, rows = _tied_join_outputs(mode, join, order)
        assert not rows and not table.num_rows
        if mode != "rows":
            assert set(table.column_names) == set(tags)


@pytest.mark.parametrize("reverse", [False, True])
def test_join_suffixes_distinguish_hashes_with_the_same_prefix(reverse: bool) -> None:
    """Disambiguate inputs by full pipeline hash in every Join mode."""
    source_id, record_id, custom = "_tag_source_id", "_tag_record_id", "_tag_rev"
    left, right = [
        ArrowTableStream(
            pa.table(
                {
                    "k": [1],
                    data: [1],
                    source_id: [owner],
                    record_id: [f"{owner}-record"],
                    custom: [f"{owner}-revision"],
                }
            ),
            tag_columns=["k"],
        )
        for data, owner in (("left_data", "left"), ("right_data_5", "right"))
    ]
    left_hash, right_hash = (
        left.pipeline_hash().to_hex(),
        right.pipeline_hash().to_hex(),
    )
    assert left_hash[0] == right_hash[0]
    assert right_hash < left_hash
    operands = (right, left) if reverse else (left, right)
    join = Join()
    columns = {"system_tags": True}
    [(tag, _)] = async_rows(join, *operands)
    kernel = StreamingJoin(join, operands)
    batches = [
        result
        for index, operand in enumerate(operands)
        for batch in operand.as_table(columns=TRANSPORT_COLUMNS).to_batches()
        for result in kernel.push(index, batch)
    ]
    expected = {
        f"{field}::{digest}:{position}": value
        for position, (digest, owner) in enumerate(
            ((right_hash, "right"), (left_hash, "left"))
        )
        for field, value in (
            (source_id, owner),
            (record_id, f"{owner}-record"),
            (custom, f"{owner}-revision"),
        )
    }
    for result in (
        tag.as_table(columns=columns),
        join(*operands).as_table(columns=columns),
        pa.Table.from_batches(batches),
    ):
        assert result.select(list(expected)).to_pylist() == [expected]


@pytest.mark.parametrize("reverse_columns", [False, True])
def test_raw_stream_rows_keep_system_tag_flags_and_metadata(
    reverse_columns: bool,
) -> None:
    """Keep both system tags and their Arrow fields through a cache-free copy."""
    schema = pa.schema(
        [
            pa.field("k", pa.int64(), False),
            pa.field("g", pa.large_string(), False),
            pa.field("x", pa.int16(), False),
            pa.field("y", pa.large_string(), True),
            pa.field(
                "_tag_rank", pa.large_string(), False, metadata={b"purpose": b"rank"}
            ),
            pa.field("_tag_label", pa.large_string(), True),
        ]
    )
    table = pa.Table.from_pylist(
        [
            {"k": 1, "g": "a", "x": 4, "y": "x", "_tag_rank": "7", "_tag_label": "a"},
            {"k": 2, "g": "b", "x": 5, "y": None, "_tag_rank": "8", "_tag_label": "b"},
        ],
        schema=schema,
    )
    if reverse_columns:
        table = table.select(list(reversed(schema.names)))
    stream = ArrowTableStream(table, tag_columns=("k", "g"))
    columns = {"system_tags": True}
    for tag, data in stream.iter_data():
        assert isinstance(tag, Tag)
        for row in (tag, tag.copy(include_cache=False)):
            got = row.as_table(columns=columns)
            assert set(got.column_names) == {"k", "g", "_tag_rank", "_tag_label"}
            assert got.schema.equals(
                table.select(got.column_names).schema, check_metadata=True
            )
        got_data = data.as_table()
        assert got_data.schema.equals(
            table.select(got_data.column_names).schema, check_metadata=True
        )


# ── inputs that are not root sources (ITL-906) ──────────────────────────────


def after_operator(source: StreamProtocol) -> StreamProtocol:
    """``source`` behind an operator that keeps every row: ``DropNulls`` on tag ``k``.

    Every source of the matrix has the non-nullable tag ``k``, so the rows and columns
    are those of ``source``; only the pipeline hash differs, as it does after any
    operator or function pod.
    """
    stream = DropNulls("k")(source)
    assert stream.pipeline_hash() != source.pipeline_hash()
    return stream


def _after_operator_case(case: Case) -> Case:
    """``case`` with every input behind ``after_operator``."""

    def make_sources() -> tuple[StreamProtocol, ...]:
        return tuple(after_operator(s) for s in case.make_sources())

    return Case(case.label, case.make_op, make_sources)


def _first_after_operator_case(case: Case) -> Case:
    """``case`` with only its first input behind ``after_operator``."""

    def make_sources() -> tuple[StreamProtocol, ...]:
        first, *rest = case.make_sources()
        return (after_operator(first), *rest)

    return Case(case.label, case.make_op, make_sources)


AFTER_OPERATOR_CASES = [
    pytest.param(_after_operator_case(c), id=f"{c.label}-all") for c in CASES
] + [
    pytest.param(_first_after_operator_case(c), id=f"{c.label}-first")
    for c in CASES
    if len(c.make_sources()) > 1
]


@pytest.mark.parametrize("case", AFTER_OPERATOR_CASES)
def test_async_rows_equal_sync_rows_after_an_operator(case: Case) -> None:
    """Every operator's async path equals its sync path when an input is not a source.

    System-tag column names of ``MergeJoin`` (name-extending), ``Batch`` and ``GroupBy``
    (reducing) end in the input's pipeline hash; the async path must use the hash of the
    stream the rows came from, not that of the rows rebuilt into a table.
    """
    sources = case.make_sources()
    assert_equivalent(
        sync_rows(case.make_op(), *sources), async_rows(case.make_op(), *sources)
    )


def function_pod_stream(source_id: str, offset: int) -> StreamProtocol:
    """A function pod's output on tag ``k: int16``: ``x = a + offset`` as ``int``."""
    source = _source(
        {"k": pa.array([1, 2, 3], pa.int16()), "a": pa.array([1, 2, 3], pa.int8())},
        tags=("k",),
        source_id=source_id,
    )

    def shift(a: int) -> int:
        return a + offset

    pod = FunctionPod(
        PythonDataFunction(shift, output_keys="x", function_name=f"shift_{source_id}")  # pyright: ignore[reportArgumentType]  # PythonDataFunction is not yet typed as matching DataFunctionProtocol (baselined in other tests); it works at runtime
    )
    return pod(source)


FUNCTION_POD_CASES = [
    Case(
        "merge_join",
        MergeJoin,
        lambda: (function_pod_stream("p", 0), function_pod_stream("q", 10)),
    ),
    Case(
        "merge_join_with_source",
        MergeJoin,
        lambda: (
            function_pod_stream("p", 0),
            _source(
                {
                    "k": pa.array([1, 2, 3], pa.int16()),
                    "x": pa.array([7, 8, 9], pa.int64()),
                },
                tags=("k",),
                source_id="r",
            ),
        ),
    ),
    Case("join", Join, lambda: (function_pod_stream("p", 0), source_b())),
    Case("semijoin", SemiJoin, lambda: (function_pod_stream("p", 0), source_b())),
    Case(
        "batch_2", lambda: Batch(batch_size=2), lambda: (function_pod_stream("p", 0),)
    ),
    Case("batch_all", Batch, lambda: (function_pod_stream("p", 0),)),
    Case("group_by", lambda: GroupBy(["k"]), lambda: (function_pod_stream("p", 0),)),
    Case(
        "polars_filter",
        lambda: PolarsFilter(constraints={"k": 1}),
        lambda: (function_pod_stream("p", 0),),
    ),
]


@pytest.mark.parametrize(
    "case", FUNCTION_POD_CASES, ids=[c.label for c in FUNCTION_POD_CASES]
)
def test_async_rows_equal_sync_rows_after_a_function_pod(case: Case) -> None:
    """The async path equals the sync path when an input is a function pod's output."""
    sources = case.make_sources()
    assert_equivalent(
        sync_rows(case.make_op(), *sources), async_rows(case.make_op(), *sources)
    )


@pytest.mark.parametrize(
    "make_op",
    [lambda: Batch(batch_size=2), Batch, lambda: GroupBy(["ta"])],
    ids=["batch_2", "batch_all", "group_by"],
)
def test_reducing_operator_names_system_tags_after_its_input(
    make_op: Callable[[], StaticOutputOperatorPod],
) -> None:
    """A folded system-tag column name ends in the input's pipeline hash on both paths.

    System tag rule 3: ``Batch`` and ``GroupBy`` append ``::{pipeline_hash}`` of their
    input. The input here is an operator's output, whose pipeline hash is not the
    schema-only hash of its rows.
    """
    stream = after_operator(source_a())
    suffix = stream.pipeline_hash().to_hex()
    for rows in (sync_rows(make_op(), stream), async_rows(make_op(), stream)):
        for tag, _ in rows:
            names = list(tag.system_tags())
            assert names
            assert all(name.endswith(f"::{suffix}") for name in names), names


@CASE
def test_async_execute_requires_input_pipeline_hashes(case: Case) -> None:
    """Every operator's ``async_execute`` takes the input pipeline hashes, always.

    Without them a barrier path would name system tags after a schema-only hash,
    unlike the sync path (ITL-906), so there is no default to fall back on.
    """
    channels: list[Channel[Row]] = [Channel() for _ in case.make_sources()]
    output: Channel[Row] = Channel()
    with pytest.raises(TypeError, match="input_pipeline_hashes"):
        case.make_op().async_execute(  # pyright: ignore[reportCallIssue]  # the missing keyword is the point
            [channel.reader for channel in channels], output.writer
        )


@pytest.mark.parametrize(
    "case",
    [
        c
        for c in CASES
        if c.label
        in (
            "join_2",
            "join_3",
            "merge_join",
            "batch_2",
            "batch_all",
            "group_by",
            "polars_filter",
        )
    ],
    ids=lambda c: c.label,
)
def test_barrier_async_rejects_wrong_number_of_pipeline_hashes(case: Case) -> None:
    """An ``async_execute`` that uses the hashes needs one per input channel."""
    sources = case.make_sources()
    n_inputs = len(sources)

    async def run() -> None:
        channels: list[Channel[Row]] = [Channel(buffer_size=64) for _ in sources]
        for stream, channel in zip(sources, channels):
            for row in stream.iter_data():
                await channel.writer.send(row)
            await channel.writer.close()
        output: Channel[Row] = Channel(buffer_size=64)
        await case.make_op().async_execute(
            [channel.reader for channel in channels],
            output.writer,
            input_pipeline_hashes=[s.pipeline_hash() for s in sources] * 2,
        )

    message = rf"length \({2 * n_inputs}\) must match inputs length \({n_inputs}\)"
    with pytest.raises(ValueError, match=message):
        asyncio.run(run())


# ── inputs that deliver no rows (ITL-865) ───────────────────────────────────


def no_rows(source: StreamProtocol) -> StreamProtocol:
    """``source`` behind a filter that matches no row (every source has ``k`` in 1..3)."""
    stream = PolarsFilter(constraints={"k": 0})(source)
    assert list(stream.iter_data()) == []
    return stream


def _zero_row_cases() -> list[Any]:
    """Every case with all inputs empty, and each multi-input case with one input empty."""
    params: list[Any] = []
    for case in CASES:
        if "exact_values" in case.label:
            # ``no_rows`` filters with ``PolarsFilter``, which carries every column
            # through Polars and panics on ``decimal256``; these cases' zero-row
            # inputs are tested in ``test_join_arrow_values.py``.
            continue
        n_inputs = len(case.make_sources())
        empty_sets = [tuple(range(n_inputs))]
        if n_inputs > 1:
            empty_sets += [(i,) for i in range(n_inputs)]
        for empty in empty_sets:

            def make_sources(
                case: Case = case, empty: tuple[int, ...] = empty
            ) -> tuple[StreamProtocol, ...]:
                return tuple(
                    no_rows(s) if i in empty else s
                    for i, s in enumerate(case.make_sources())
                )

            suffix = "all" if len(empty) == n_inputs else f"input_{empty[0]}"
            params.append(
                pytest.param(
                    Case(case.label, case.make_op, make_sources),
                    id=f"{case.label}-empty_{suffix}",
                )
            )
    return params


@pytest.mark.parametrize("case", _zero_row_cases())
def test_async_rows_equal_sync_rows_when_an_input_has_no_rows(case: Case) -> None:
    """An input with no rows gives the sync path's rows on the async path, never an error.

    The operator is applied to its inputs first, ``op(...)``, as an operator node does when
    the graph is built: ``SemiJoin`` with an empty right input reads the common keys that
    application recorded, because a channel with no rows says nothing about its columns
    (ITL-858).
    """
    sources = case.make_sources()
    expected = sync_rows(case.make_op(), *sources)
    op = case.make_op()
    _ = op(*sources)
    actual = async_rows(op, *sources)
    assert len(actual) == len(expected)
    assert_equivalent(expected, actual)


def test_add_tags_on_a_raw_stream_without_tags() -> None:
    """A raw stream with no tags and no system tags: one tagged row per row on both paths.

    Each row's tag table has no columns, so no rows (ITL-1196); the async path must
    still give every row its new tags. Outside the matrix, whose pairing needs tags.
    """
    stream = ArrowTableStream(pa.table({"x": pa.array([1, 2], pa.int8())}))
    expected = sync_rows(AddTags({"cohort": "A"}), stream)
    actual = async_rows(AddTags({"cohort": "A"}), stream)
    assert [tag.as_dict() for tag, _ in actual] == [{"cohort": "A"}, {"cohort": "A"}]
    assert [data.as_dict() for _, data in actual] == [{"x": 1}, {"x": 2}]
    assert len(actual) == len(expected)
    for (tag, data), (sync_tag, sync_data) in zip(actual, expected, strict=True):
        assert tag.arrow_schema(columns={"system_tags": True}) == sync_tag.arrow_schema(
            columns={"system_tags": True}
        )
        assert tag.content_hash() == sync_tag.content_hash()
        assert data.content_hash() == sync_data.content_hash()


def test_drop_nulls_without_tag_columns() -> None:
    """A stream without tag columns: the async path drops the same rows, in order.

    Outside the matrix, whose pairing needs unique tag rows.
    """
    source = _source(
        {
            "x": pa.array([1, None, 3], pa.int8()),
            "s": pa.array(["a", "b", "c"], pa.string()),
        },
        tags=(),
        source_id="tagless",
        nullable=("x", "s"),
    )
    expected = sync_rows(DropNulls("x"), source)
    actual = async_rows(DropNulls("x"), source)
    assert [data.as_dict() for _, data in actual] == [
        {"x": 1, "s": "a"},
        {"x": 3, "s": "c"},
    ]
    assert len(actual) == len(expected)
    for (tag, data), (sync_tag, sync_data) in zip(actual, expected):
        assert data.arrow_schema() == sync_data.arrow_schema()
        assert data.content_hash() == sync_data.content_hash()
        assert data.source_info() == sync_data.source_info()
        assert tag.arrow_schema(columns={"system_tags": True}) == sync_tag.arrow_schema(
            columns={"system_tags": True}
        )
        assert list(tag.system_tags().items()) == list(sync_tag.system_tags().items())

    # No names: both data columns are tested and narrowed on both paths.
    source = _source(
        {
            "x": pa.array([1, None, 3], pa.int8()),
            "s": pa.array(["a", "b", None], pa.string()),
        },
        tags=(),
        source_id="tagless",
        nullable=("x", "s"),
    )
    expected = sync_rows(DropNulls(), source)
    actual = async_rows(DropNulls(), source)
    assert [data.as_dict() for _, data in actual] == [{"x": 1, "s": "a"}]
    assert len(actual) == len(expected) == 1
    for (_, data), (_, sync_data) in zip(actual, expected):
        assert data.arrow_schema() == sync_data.arrow_schema()
        assert [f.nullable for f in data.arrow_schema()] == [False, False]
        assert data.content_hash() == sync_data.content_hash()
        assert data.source_info() == sync_data.source_info()


# Every case: the async path carries the sync path's source info (ITL-838 / ITL-1040 fixed
# the select and drop cases, whose dropped columns' source info used to survive).
PROVENANCE_CASES = [pytest.param(c, id=c.label) for c in CASES]


def test_group_by_keeps_only_key_tags_on_both_paths() -> None:
    """Both paths drop the non-key tags and keep the data lists (ITL-1070).

    ``source_a`` has tags ``k`` and ``ta``; grouping by ``ta`` drops ``k``, and
    the data of every row holds only the input's data columns, ordered by ``k``.
    """
    _, data_keys = source_a().keys()
    results = []
    for rows in (
        sync_rows(GroupBy(["ta"]), source_a()),
        async_rows(GroupBy(["ta"]), source_a()),
    ):
        for tag, data in rows:
            assert set(tag.keys()) == {"ta"}
            assert set(data.keys()) == set(data_keys)
        results.append(
            sorted(
                (tag.as_dict()["ta"], data.as_table().to_pylist()[0])
                for tag, data in rows
            )
        )
    assert results[0] == results[1]


@pytest.mark.parametrize("case", PROVENANCE_CASES)
def test_async_provenance_equals_sync(case: Case) -> None:
    """The async path carries the sync path's per-row source info."""
    sources = case.make_sources()
    assert_same_provenance(
        sync_rows(case.make_op(), *sources), async_rows(case.make_op(), *sources)
    )


@pytest.mark.parametrize("empty", [False, True], ids=["rows", "no_rows"])
def test_batch_of_a_batch_keeps_its_data_tags_on_both_paths(empty: bool) -> None:
    """A batched data-tag batched again nests one level deeper, in both roles.

    Outside the matrix: its list-valued ``k`` cannot be emptied by ``no_rows``, so the
    rows are removed before the first ``Batch`` (ITL-1017).
    """
    source = source_a(with_data_tags=True)
    batched = Batch(batch_size=2)(no_rows(source) if empty else source)
    expected = sync_rows(Batch(), batched)
    op = Batch()
    _ = op(batched)
    actual = async_rows(op, batched)
    assert len(actual) == len(expected) == (0 if empty else 1)
    assert_equivalent(expected, actual)
    assert_same_provenance(expected, actual)
    for tag, data in actual:
        assert tag["k"] == data["k"] == [[1, 2], [3]]


def test_semijoin_with_nested_columns() -> None:
    """SemiJoin over inputs with struct and list data columns, both paths."""
    sources = (source_a(), source_b())
    assert_equivalent(sync_rows(SemiJoin(), *sources), async_rows(SemiJoin(), *sources))


def test_arrow_hasher_hash_schema_with_extension_type() -> None:
    """``hash_schema`` hashes a logical (extension) column with its identity (ITL-846).

    The extension name and metadata are part of the hash, so the schema does not hash like
    one holding the extension's storage type.
    """
    ext_type = _logical_column([Path("/a")], Path).type
    assert isinstance(ext_type, pa.ExtensionType)
    hasher = get_default_context().arrow_hasher
    ext_hash = hasher.hash_schema(pa.schema([pa.field("p", ext_type)]))  # pyright: ignore[reportAttributeAccessIssue]  # concrete hasher method, not on the protocol
    storage_hash = hasher.hash_schema(pa.schema([pa.field("p", ext_type.storage_type)]))  # pyright: ignore[reportAttributeAccessIssue]  # concrete hasher method, not on the protocol
    assert ext_hash != storage_hash


# ── Data meta columns (ITL-854) ─────────────────────────────────────────────


def _meta_table(data: DataProtocol) -> pa.Table:
    """The data's meta (``__``-prefixed) columns alone, in their stored order."""
    return data.as_table(columns={"meta": True}).select(list(data.meta_columns))


def assert_same_meta(expected: list[Row], actual: list[Row]) -> None:
    """Assert the async rows carry the sync rows' meta columns.

    Names, order, Arrow types, nullability and values must all match.
    """
    for (_, data), (_, sync_data) in _paired(expected, actual):
        assert list(data.meta_columns) == list(sync_data.meta_columns)
        assert data.arrow_schema(columns={"meta": True}) == sync_data.arrow_schema(
            columns={"meta": True}
        )
        assert _meta_table(data).schema == _meta_table(sync_data).schema
        assert _meta_table(data).to_pylist() == _meta_table(sync_data).to_pylist()


def _with_meta(source: StreamProtocol, meta: dict[str, Column]) -> ArrowTableStream:
    """``source`` as a stream whose every ``Data`` also carries ``meta`` columns."""
    table = source.as_table(columns={"source": True, "system_tags": True})
    for name, column in meta.items():
        table = table.append_column(name, column)
    tags, data = source.keys()
    data_tags = [name for name in tags if name in data]
    return ArrowTableStream(table, tag_columns=tags, data_tags=data_tags)


def _meta_columns(prefix: str, n_rows: int) -> dict[str, Column]:
    """Meta columns named after ``prefix``: non-null ``int8``, nullable ``string``
    and nullable ``list<int8>``."""
    columns: dict[str, Column] = {
        f"__{prefix}_i8": pa.array(range(n_rows), pa.int8()),
        f"__{prefix}_s": pa.array(
            [None if i == 1 else f"{prefix}{i}" for i in range(n_rows)], pa.string()
        ),
        f"__{prefix}_l": pa.array([[i] for i in range(n_rows)], pa.list_(pa.int8())),
    }
    table = pa.table(list(columns.values()), names=list(columns))
    schema = pa.schema(
        [f.with_nullable(f.name != f"__{prefix}_i8") for f in table.schema]
    )
    table = table.cast(schema)
    return {name: table.column(name) for name in table.column_names}


def _meta_case(case: Case) -> Case:
    """``case`` with each source carrying its own, distinctly named meta columns."""

    def make_sources() -> tuple[StreamProtocol, ...]:
        sources = case.make_sources()
        return tuple(
            _with_meta(s, _meta_columns(f"m{i}", s.as_table().num_rows))
            for i, s in enumerate(sources)
        )

    return Case(case.label, case.make_op, make_sources)


# Every operator, with each input carrying its own meta columns. No operator keeps
# them, on either path (ITL-1080; see ``test_no_operator_carries_raw_stream_meta``).
META_CASES = [pytest.param(_meta_case(c), id=c.label) for c in CASES]


@pytest.mark.parametrize("case", META_CASES)
def test_async_meta_equals_sync(case: Case) -> None:
    """The async path's Data meta columns equal the sync path's: none, on both (ITL-1080)."""
    sources = case.make_sources()
    expected = sync_rows(case.make_op(), *sources)
    actual = async_rows(case.make_op(), *sources)
    assert_equivalent(expected, actual)
    assert_same_meta(expected, actual)


def meta_stream(
    source_id: str, value_column: str, meta: Sequence[str]
) -> ArrowTableStream:
    """A two-row stream on tag ``k: int16`` with ``int8`` meta columns ``meta``."""
    columns: dict[str, Column] = {
        "k": pa.array([1, 2], pa.int16()),
        value_column: pa.array([3, 4], pa.int8()),
    }
    source = _source(columns, tags=("k",), source_id=source_id)
    offset = sum(map(ord, source_id))
    return _with_meta(
        source,
        {
            name: pa.array([offset + i, offset + i + 1], pa.int8())
            for i, name in enumerate(meta)
        },
    )


def double_a(a: int) -> int:
    return a * 2


def double_b(b: int) -> int:
    return b * 2


def double_c(c: int) -> int:
    return c * 2


def cached_pod_stream(column: str, function: Callable[[int], int]) -> StreamProtocol:
    """A cached function pod's output on tag ``k: int16``.

    Every row's ``Data`` carries the pod's ``__computed`` meta column, which the
    stream's ``output_schema()`` does not list, so two such streams collide on it
    and still pass ``Join``'s input validation.
    """
    source = _source(
        {
            "k": pa.array([1, 2], pa.int16()),
            column: pa.array([3, 4], pa.int8()),
        },
        tags=("k",),
        source_id=column,
    )
    function_pod = FunctionPod(
        PythonDataFunction(function, output_keys=f"out_{column}")  # pyright: ignore[reportArgumentType]  # PythonDataFunction is not yet typed as matching DataFunctionProtocol (baselined in other tests); it works at runtime
    )
    pod = CachedFunctionPod(function_pod, result_database=InMemoryArrowDatabase())
    return pod(source)


# ── the issue's own example, pinned ────────────────────────────────────────


def _narrow_source(column: str, source_id: str) -> ArrowTableSource:
    table = pa.table(
        {"k": pa.array([1, 2], pa.int16()), column: pa.array([3, 4], pa.int8())}
    )
    # Its hashes are pinned below: plain tags, as in v0.3 (ITL-1023).
    return ArrowTableSource(
        table, tag_columns=["k"], source_id=source_id, tag_only_columns=True
    )


# Recorded from the sync path on main (ab544982) before the ITL-837 fix. The sync
# path must not change; the async path must now produce the same values. Row hashes
# re-recorded in starfix hash format 2 (arrow_v1, ITL-910); the stream hashes did not move.
PINNED_ROW_HASHES = {
    1: (
        "arrow_v1:0000027e1a4693c531d4411fafa68a1ac623a0ed3f04a6402de0fb8f040f0aba717ae8",
        "arrow_v1:0000025c4232f42a6012b104827b2c4731e143af6044e010e9a37ae5ffa82fe3ae7153",
    ),
    2: (
        "arrow_v1:000002e3b4cd9f773e0263ba270d251b90058702fa282e129feebdbc428d832080752e",
        "arrow_v1:00000218de95b54e8987999a339fe1726957da66219b529c4699be853334833e71f60e",
    ),
}
# Moved once for ITL-1425 (source ids gained their kind part; the class name left the
# source identity); the pipeline hash did not move.
PINNED_STREAM_CONTENT_HASH = (
    "semantic_v1:b4523fe14f07e020689bd56f149c34e8ad1184e47d67425d47880472c1336862"
)
PINNED_STREAM_PIPELINE_HASH = (
    "semantic_v1:6d8e7c5123d673755b71714a7159774d4c76bad30a6291dc8d3e6051a71dcd39"
)


def test_issue_example_types_and_pinned_hashes() -> None:
    """ITL-837's example: ``k: int16``, ``a``/``b: int8`` keep their types on both paths."""
    left, right = _narrow_source("a", "l"), _narrow_source("b", "r")
    stream = Join()(left, right)
    assert stream.content_hash().to_string() == PINNED_STREAM_CONTENT_HASH
    assert stream.pipeline_hash().to_string() == PINNED_STREAM_PIPELINE_HASH
    for rows in (sync_rows(Join(), left, right), async_rows(Join(), left, right)):
        assert len(rows) == 2
        for tag, data in rows:
            assert tag.arrow_schema().field("k").type == pa.int16()
            assert data.arrow_schema().field("a").type == pa.int8()
            assert data.arrow_schema().field("b").type == pa.int8()
            tag_hash, data_hash = PINNED_ROW_HASHES[cast(int, tag["k"])]
            assert tag.content_hash().to_string() == tag_hash
            assert data.content_hash().to_string() == data_hash


# ── shared join keys whose Arrow types disagree ─────────────────────────────


def _key_source(key: Column, column: str, source_id: str) -> ArrowTableSource:
    table = pa.Table.from_arrays(
        [key, pa.array([1, 2], pa.int8())], names=["k", column]
    )
    return ArrowTableSource(
        table, tag_columns=["k"], source_id=source_id, tag_only_columns=True
    )


DISAGREEING_KEYS = [
    pytest.param(pa.int16(), pa.int32(), id="int16-int32"),
    pytest.param(pa.int8(), pa.uint8(), id="int8-uint8"),
    pytest.param(pa.float32(), pa.float64(), id="float32-double"),
]
KEYS = pytest.mark.parametrize(("left_type", "right_type"), DISAGREEING_KEYS)
# The message names the column and both Arrow types, in either order.
_KEY_MESSAGE = r"column 'k': (\w+) in one input and (\w+) in the other"


def _disagreeing_sources(
    left_type: pa.DataType, right_type: pa.DataType, matching: bool = True
) -> tuple[ArrowTableSource, ArrowTableSource]:
    """Two sources whose ``k`` types disagree; with ``matching=False`` no key matches."""
    right_values = [1, 2] if matching else [10, 20]
    return (
        _key_source(pa.array([1, 2], left_type), "a", "l"),
        _key_source(pa.array(right_values, right_type), "b", "r"),
    )


# The error must not depend on whether any key values match.
MATCHING = pytest.mark.parametrize("matching", [True, False], ids=["match", "disjoint"])


@KEYS
@MATCHING
def test_sync_join_rejects_disagreeing_key_types(
    left_type: pa.DataType, right_type: pa.DataType, matching: bool
) -> None:
    """A shared tag key with different Arrow types is an error, never a conversion."""
    left, right = _disagreeing_sources(left_type, right_type, matching)
    for operands in ((left, right), (right, left)):
        with pytest.raises(InputValidationError, match=_KEY_MESSAGE) as excinfo:
            _ = Join()(*operands).as_table()
        found = re.search(_KEY_MESSAGE, str(excinfo.value))
        assert found is not None
        assert set(found.groups()) == {str(left_type), str(right_type)}


@KEYS
@MATCHING
def test_async_join_rejects_disagreeing_key_types(
    left_type: pa.DataType, right_type: pa.DataType, matching: bool
) -> None:
    """The async path rejects the same inputs with the same error."""
    left, right = _disagreeing_sources(left_type, right_type, matching)
    for operands in ((left, right), (right, left)):
        # The merge runs inside the join's task group, which wraps the error.
        with pytest.raises(ExceptionGroup) as excinfo:
            _ = async_rows(Join(), *operands)
        assert excinfo.group_contains(InputValidationError, match=_KEY_MESSAGE)


@MATCHING
def test_join_rejects_disagreeing_key_types_three_inputs(matching: bool) -> None:
    """The check also applies to the staggered (three-input) path, sync and async."""
    left, right = _disagreeing_sources(pa.int16(), pa.int32(), matching)
    third = _key_source(pa.array([1, 2], pa.int16()), "c", "t")
    with pytest.raises(InputValidationError, match=_KEY_MESSAGE):
        _ = Join()(left, right, third).as_table()
    with pytest.raises(ExceptionGroup) as excinfo:
        _ = async_rows(Join(), left, right, third)
    assert excinfo.group_contains(InputValidationError, match=_KEY_MESSAGE, depth=None)


@pytest.mark.parametrize(
    ("left_type", "right_type"),
    [
        pytest.param(pa.string(), pa.large_string(), id="string"),
        pytest.param(pa.binary(), pa.large_binary(), id="binary"),
    ],
)
def test_join_accepts_layout_only_key_difference(
    left_type: pa.DataType, right_type: pa.DataType
) -> None:
    """Keys that differ only in layout normalize and join, identically on both paths."""
    values = ["x", "y"] if pa.types.is_string(left_type) else [b"x", b"y"]
    left = _key_source(pa.array(values, left_type), "a", "l")
    right = _key_source(pa.array(values, right_type), "b", "r")
    for operands in ((left, right), (right, left)):
        expected = sync_rows(Join(), *operands)
        assert len(expected) == 2
        assert_equivalent(expected, async_rows(Join(), *operands))


# ── shared tags whose values are lists, structs or null (ITL-1044) ─────────

_NAN = float("nan")


def _tag_source(
    key_type: pa.DataType,
    keys: list[Any],
    id_name: str,
    data_name: str,
    source_id: str,
) -> ArrowTableSource:
    """A source with tags (``<id_name>``, ``k``) and one data column.

    The tag columns are not in alphabetical order and the rows are not sorted
    by ``k``: an input already in tag order once hid a defect.
    """
    ids = list(range(len(keys), 0, -1))
    table = pa.Table.from_arrays(
        [
            pa.array(ids, pa.int64()),
            pa.array(keys, key_type),
            pa.array(ids, pa.int16()),
        ],
        names=[id_name, "k", data_name],
    )
    return ArrowTableSource(
        table,
        tag_columns=[id_name, "k"],
        source_id=source_id,
        tag_only_columns=True,
    )


_LIST_INT = pa.large_list(pa.int64())
_NESTED = pa.large_list(pa.large_list(pa.int64()))
_STRUCT = pa.struct([("x", pa.int64()), ("y", pa.large_list(pa.int64()))])

KEY_CASES = [
    pytest.param(
        _LIST_INT,
        [[3, 1], [1, 2], [2, 1], [1, 2]],
        [[1, 2], [2, 1], [9], [1, 2]],
        id="list_int_many_to_many",
    ),
    pytest.param(
        pa.large_list(pa.large_string()),
        [["b", "a"], ["a"], ["a", "b"]],
        [["a", "b"], ["a"], ["b", "a"], ["a"]],
        id="list_string",
    ),
    pytest.param(
        _NESTED,
        [[[1], [2, 3]], [[2, 3], [1]], [[]], [[1], None]],
        [[[1], [2, 3]], [[]], [[1], None], []],
        id="nested_list",
    ),
    pytest.param(
        _STRUCT,
        [{"x": 2, "y": [1]}, {"x": 1, "y": None}, {"x": None, "y": None}],
        [{"x": 1, "y": None}, {"x": 2, "y": [1]}, {"x": None, "y": None}],
        id="struct",
    ),
    pytest.param(
        _LIST_INT,
        [[None, 1], [1, None], [None], [1]],
        [[1, None], [None], [None, 1], [None]],
        id="null_element",
    ),
    pytest.param(
        _LIST_INT,
        [None, [1], None, []],
        [[1], None, [], None],
        id="null_list_and_empty_list",
    ),
    pytest.param(
        _STRUCT,
        [None, {"x": None, "y": None}, {"x": 1, "y": []}],
        [{"x": None, "y": None}, None, {"x": 1, "y": []}],
        id="null_struct_and_struct_of_nulls",
    ),
    pytest.param(
        pa.large_list(pa.float64()),
        [[_NAN, 1.0], [0.0], [1.0, _NAN]],
        [[_NAN, 1.0], [-0.0], [_NAN]],
        id="nan_in_list",
    ),
    pytest.param(pa.float64(), [_NAN, 1.0, 0.0], [_NAN, 2.0, -0.0], id="nan"),
    pytest.param(pa.int64(), [3, None, 1], [None, 1, 2], id="null_primitive"),
    pytest.param(
        pa.large_string(), [None, "a", "b"], [None, "b", "a"], id="null_string"
    ),
]
JOIN_KEYS = pytest.mark.parametrize(("key_type", "left_keys", "right_keys"), KEY_CASES)


def _key_sources(
    key_type: pa.DataType, left_keys: list[Any], right_keys: list[Any]
) -> tuple[ArrowTableSource, ArrowTableSource]:
    return (
        _tag_source(key_type, left_keys, "zl", "a", "left"),
        _tag_source(key_type, right_keys, "zr", "b", "right"),
    )


@JOIN_KEYS
def test_async_join_matches_shared_tags_as_the_sync_join_does(
    key_type: pa.DataType, left_keys: list[Any], right_keys: list[Any]
) -> None:
    """Shared tags of any type match on both paths by the same equality (ITL-1044)."""
    left, right = _key_sources(key_type, left_keys, right_keys)
    for operands in ((left, right), (right, left)):
        expected = sync_rows(Join(), *operands)
        assert_equivalent(expected, async_rows(Join(), *operands))


@JOIN_KEYS
def test_async_semijoin_matches_shared_tags_as_the_sync_semijoin_does(
    key_type: pa.DataType, left_keys: list[Any], right_keys: list[Any]
) -> None:
    """``SemiJoin`` keeps the same left rows on both paths for these keys."""
    left, right = _key_sources(key_type, left_keys, right_keys)
    # ``SemiJoin`` is ordered: both operand orders.
    for operands in ((left, right), (right, left)):
        expected = sync_rows(SemiJoin(), *operands)
        assert_equivalent(expected, async_rows(SemiJoin(), *operands))


def test_async_join_matches_a_shared_list_tag_across_three_inputs() -> None:
    """The staggered N-ary join matches list-valued tags like the sync join."""
    left, right = _key_sources(
        _LIST_INT, [[3, 1], [1, 2], [2, 1], [1, 2]], [[1, 2], [2, 1], [9], [1, 2]]
    )
    third = _tag_source(_LIST_INT, [[2, 1], [1, 2], None], "zt", "c", "third")
    for operands in ((left, right, third), (third, left, right)):
        expected = sync_rows(Join(), *operands)
        assert expected
        assert_equivalent(expected, async_rows(Join(), *operands))


# ── null join keys (ITL-1050) ───────────────────────────────────────────────

NULL_KEY_CASES = [
    pytest.param(["a", None, "b"], [None, "a", "b"], id="null_on_both_sides"),
    pytest.param(["a", None, "b"], ["b", "a", "c"], id="null_on_one_side"),
    pytest.param([None, None, None], [None, None], id="all_null_key_column"),
    pytest.param([None, None], ["b", "a"], id="all_null_on_one_side"),
]
NULL_KEYS = pytest.mark.parametrize(("left_keys", "right_keys"), NULL_KEY_CASES)


def _null_key_source(
    keys: list[str | None], id_name: str, data_name: str, source_id: str
) -> ArrowTableSource:
    """Tags (``<id_name>``, nullable ``g``) out of tag order, one data column."""
    ids = list(range(len(keys), 0, -1))
    return _tag_source(
        pa.large_string(), keys, id_name, data_name, source_id
    ).__class__(
        pa.Table.from_arrays(
            [
                pa.array(ids, pa.int64()),
                pa.array(keys, pa.large_string()),
                pa.array(ids, pa.int16()),
            ],
            names=[id_name, "g", data_name],
        ),
        tag_columns=[id_name, "g"],
        source_id=source_id,
    )


@NULL_KEYS
@pytest.mark.parametrize("operator", [Join, SemiJoin], ids=["join", "semijoin"])
def test_async_null_key_matches_nothing_as_the_sync_path_does(
    operator: Callable[[], StaticOutputOperatorPod],
    left_keys: list[str | None],
    right_keys: list[str | None],
) -> None:
    """A null in a shared tag matches nothing, on both paths, in both operand orders."""
    left = _null_key_source(left_keys, "zl", "a", "left")
    right = _null_key_source(right_keys, "zr", "b", "right")
    for operands in ((left, right), (right, left)):
        expected = sync_rows(operator(), *operands)
        assert_equivalent(expected, async_rows(operator(), *operands))


@NULL_KEYS
def test_async_null_key_in_a_three_input_join_matches_nothing(
    left_keys: list[str | None], right_keys: list[str | None]
) -> None:
    """The staggered N-ary join also never matches a null key."""
    left = _null_key_source(left_keys, "zl", "a", "left")
    right = _null_key_source(right_keys, "zr", "b", "right")
    third = _null_key_source([None, "a", "b"], "zt", "c", "third")
    for operands in ((left, right, third), (third, right, left)):
        assert_equivalent(sync_rows(Join(), *operands), async_rows(Join(), *operands))


def _merge_null_key_source(
    keys: list[str | None], source_id: str, offset: int
) -> ArrowTableSource:
    """A ``MergeJoin`` input: nullable tag ``g``, colliding data column ``x``."""
    ids = list(range(len(keys), 0, -1))
    return ArrowTableSource(
        pa.Table.from_arrays(
            [
                pa.array(ids, pa.int64()),
                pa.array(keys, pa.large_string()),
                pa.array([i + offset for i in ids], pa.int16()),
            ],
            names=[f"z{source_id}", "g", "x"],
        ),
        tag_columns=[f"z{source_id}", "g"],
        source_id=source_id,
        tag_only_columns=True,
    )


@NULL_KEYS
def test_async_merge_join_with_null_tags_equals_sync(
    left_keys: list[str | None], right_keys: list[str | None]
) -> None:
    """``MergeJoin`` agrees on both paths when a tag is null."""
    left = _merge_null_key_source(left_keys, "l", 0)
    right = _merge_null_key_source(right_keys, "r", 10)
    for operands in ((left, right), (right, left)):
        assert_equivalent(
            sync_rows(MergeJoin(), *operands), async_rows(MergeJoin(), *operands)
        )


# A name that is a tag in one input and a data column in another (ITL-940): both paths raise
# the same InputValidationError, never a KeyError or rows whose tag and data values differ.
def _tag_data_sources() -> tuple[ArrowTableSource, ArrowTableSource]:
    tag_side = _source(
        {"x": pa.array([1, 2], pa.int64()), "a": pa.array([3, 4], pa.int64())},
        tags=("x",),
        source_id="tag_side",
    )
    data_side = _source(
        {
            "k": pa.array([1, 2], pa.int64()),
            "x": pa.array([1, 2], pa.int64()),
            "b": pa.array([5, 6], pa.int64()),
        },
        tags=("k",),
        source_id="data_side",
    )
    return tag_side, data_side


_TAG_DATA_MESSAGE = r"column 'x' is a tag in the (first|second) input and a data column"


@pytest.mark.parametrize("operator", [Join, MergeJoin], ids=["join", "merge_join"])
def test_join_paths_reject_a_tag_and_a_data_column_of_one_name(
    operator: type[Join] | type[MergeJoin],
) -> None:
    tag_side, data_side = _tag_data_sources()
    for operands in ((tag_side, data_side), (data_side, tag_side)):
        with pytest.raises(InputValidationError, match=_TAG_DATA_MESSAGE):
            _ = operator()(*operands)
        with pytest.raises(BaseException) as excinfo:
            _ = async_rows(operator(), *operands)
        # Join's merge runs inside a task group, which wraps the error.
        errors = (
            excinfo.value.exceptions
            if isinstance(excinfo.value, BaseExceptionGroup)
            else (excinfo.value,)
        )
        assert any(
            isinstance(e, InputValidationError) and re.search(_TAG_DATA_MESSAGE, str(e))
            for e in errors
        ), errors


# ── keys that differ below one microsecond (CodeRabbit, PR #351) ────────────

_NS_TYPES = [
    pytest.param(pa.time64("ns"), id="time64_ns"),
    pytest.param(pa.timestamp("ns"), id="timestamp_ns"),
    pytest.param(pa.duration("ns"), id="duration_ns"),
]


@pytest.mark.parametrize("key_type", _NS_TYPES)
@pytest.mark.parametrize("nested", [False, True], ids=["top_level", "in_list"])
@pytest.mark.parametrize("operator", [Join, SemiJoin], ids=["join", "semijoin"])
def test_async_keys_differing_below_a_microsecond_stay_apart(
    operator: Callable[[], StaticOutputOperatorPod],
    nested: bool,
    key_type: pa.DataType,
) -> None:
    """Nanosecond keys that ``as_py()`` would merge do not match, as in the sync path."""
    left_keys: list[Any] = [3, 1, 2]
    right_keys: list[Any] = [2, 1, 4]
    arrow_type: pa.DataType = key_type
    if nested:
        left_keys = [[k] for k in left_keys]
        right_keys = [[k] for k in right_keys]
        arrow_type = pa.large_list(key_type)
    left, right = _key_sources(arrow_type, left_keys, right_keys)
    for operands in ((left, right), (right, left)):
        expected = sync_rows(operator(), *operands)
        assert_equivalent(expected, async_rows(operator(), *operands))
        assert len(expected) == 2 or operator is SemiJoin


# ── null logical keys and custom-named maps (Copilot, CodeRabbit; PR #351) ──


def test_async_null_logical_key_matches_nothing_as_the_sync_path_does() -> None:
    """A nullable ``Path`` tag: null rows match nothing on either path, no crash."""
    keys: list[Path | None] = [Path("/b"), None, Path("/a")]
    other: list[Path | None] = [None, Path("/a"), Path("/c")]
    sources: list[ArrowTableSource] = []
    for name, values, source_id in (("a", keys, "left"), ("b", other, "right")):
        column = _logical_column(values, Path | None)
        table = pa.Table.from_arrays(
            [pa.array([3, 2, 1], pa.int64()), column, pa.array([3, 2, 1], pa.int16())],
            names=["z" + name, "k", name],
        )
        sources.append(
            ArrowTableSource(
                table,
                tag_columns=["z" + name, "k"],
                source_id=source_id,
                tag_only_columns=True,
            )
        )
    left, right = sources
    for operator in (Join, SemiJoin):
        for operands in ((left, right), (right, left)):
            expected = sync_rows(operator(), *operands)
            assert_equivalent(expected, async_rows(operator(), *operands))


# ── no operator carries its inputs' Data meta columns (ITL-1080, rule B) ────


def _assert_no_input_meta(rows: list[Row]) -> None:
    """No output row carries a Data meta column."""
    for _, data in rows:
        assert data.meta_columns == ()
        assert not [
            name
            for name in data.as_table(all_info=True).column_names
            if "__m" in name or "__computed" in name
        ]


@pytest.mark.parametrize(
    "case", [pytest.param(_meta_case(c), id=c.label) for c in CASES]
)
def test_no_operator_carries_raw_stream_meta(case: Case) -> None:
    """A raw ``ArrowTableStream``'s ``__`` columns reach no operator output, on either path.

    Join's rule (ITL-854/857), generalized to every operator: meta columns describe how
    an input row was produced; an operator's output row was produced by the operator.
    The prediction leaves the ``__`` names out as well.
    """
    sources = case.make_sources()
    expected = sync_rows(case.make_op(), *sources)
    actual = async_rows(case.make_op(), *sources)
    _assert_no_input_meta(expected)
    _assert_no_input_meta(actual)
    _, data_schema = case.make_op().output_schema(*sources)
    assert not [name for name in data_schema if name.startswith("__")]


def cached_meta_source(
    source_id: str, offset: int = 0, mergeable: bool = False
) -> StreamProtocol:
    """A cached function pod's output whose every row's ``Data`` carries ``__computed``.

    Tags ``k: int16`` and ``t: int8``; data ``y: int``, ``yl: list[int]``,
    ``yd: dict[str, int]`` and nullable ``yn: int | None``; only ``y`` and ``yl`` when
    ``mergeable``, the columns ``MergeJoin`` can merge (it cannot sort dicts or nulls).
    """
    source = _source(
        {
            "k": pa.array([1, 2, 3], pa.int16()),
            "t": pa.array([5, 5, 6], pa.int8()),
            "a": pa.array([1, 2, 3], pa.int8()),
        },
        tags=("k", "t"),
        source_id=source_id,
    )

    def outputs(a: int) -> tuple[int, list[int], dict[str, int], int | None]:
        return a + offset, [a, a + 1], {"q": a}, None if a == 2 else a

    def merged_outputs(a: int) -> tuple[int, list[int]]:
        return a + offset, [a, a + 1]

    function_pod = FunctionPod(
        PythonDataFunction(  # pyright: ignore[reportArgumentType]  # PythonDataFunction is not yet typed as matching DataFunctionProtocol (baselined in other tests); it works at runtime
            merged_outputs if mergeable else outputs,
            output_keys=("y", "yl") if mergeable else ("y", "yl", "yd", "yn"),
            function_name=f"outputs_{source_id}",
        )
    )
    pod = CachedFunctionPod(function_pod, result_database=InMemoryArrowDatabase())
    stream = pod(source)
    assert all(data.meta_columns for _, data in stream.iter_data())
    return stream


CACHED_META_CASES = [
    Case("join", Join, lambda: (cached_meta_source("p"), source_b(nested=False))),
    Case(
        "merge_join",
        MergeJoin,
        lambda: (
            cached_meta_source("p", mergeable=True),
            cached_meta_source("q", 10, mergeable=True),
        ),
    ),
    Case("semijoin", SemiJoin, lambda: (cached_meta_source("p"), source_b())),
    Case("batch_2", lambda: Batch(batch_size=2), lambda: (cached_meta_source("p"),)),
    Case("batch_all", Batch, lambda: (cached_meta_source("p"),)),
    Case("group_by", lambda: GroupBy(["t"]), lambda: (cached_meta_source("p"),)),
    Case(
        "polars_filter",
        lambda: PolarsFilter(constraints={"t": 5}),
        lambda: (cached_meta_source("p"),),
    ),
    Case("map_tags", lambda: MapTags({"t": "tb"}), lambda: (cached_meta_source("p"),)),
    Case("map_data", lambda: MapData({"y": "w"}), lambda: (cached_meta_source("p"),)),
    Case(
        "select_tag_columns",
        lambda: SelectTagColumns(["k"]),
        lambda: (cached_meta_source("p"),),
    ),
    Case(
        "select_data_columns",
        lambda: SelectDataColumns(["y"]),
        lambda: (cached_meta_source("p"),),
    ),
    Case(
        "drop_tag_columns",
        lambda: DropTagColumns(["t"]),
        lambda: (cached_meta_source("p"),),
    ),
    Case(
        "drop_data_columns",
        lambda: DropDataColumns(["yl"]),
        lambda: (cached_meta_source("p"),),
    ),
    Case("index", lambda: Index("yl", 0), lambda: (cached_meta_source("p"),)),
    Case("pick", lambda: Pick("yd", "q"), lambda: (cached_meta_source("p"),)),
    Case("drop_nulls", lambda: DropNulls("yn"), lambda: (cached_meta_source("p"),)),
    Case("drop_nulls_all", DropNulls, lambda: (cached_meta_source("p"),)),
]


@pytest.mark.parametrize(
    "case", CACHED_META_CASES, ids=[c.label for c in CACHED_META_CASES]
)
def test_no_operator_carries_cached_pod_meta(case: Case) -> None:
    """A cached pod's ``__computed`` reaches no operator output, on either path.

    The stream hides the column in ``as_table()`` but every row's ``Data`` carries it,
    so a per-row async path used to keep it while the sync path lost it.
    """
    sources = case.make_sources()
    expected = sync_rows(case.make_op(), *sources)
    actual = async_rows(case.make_op(), *sources)
    assert expected
    _assert_no_input_meta(expected)
    _assert_no_input_meta(actual)
    assert_equivalent(expected, actual)
    assert_same_meta(expected, actual)


# ── a selection that would leave no data column (ITL-1080) ──────────────────

NO_DATA_COLUMN_OPS = {
    "drop_every_data_column": lambda: DropDataColumns(["i32", "u8", "f32", "ls"]),
    "drop_every_data_column_not_strict": lambda: DropDataColumns(
        ["i32", "u8", "f32", "ls", "absent"], strict=False
    ),
    "select_no_data_column_not_strict": lambda: SelectDataColumns(
        ["absent"], strict=False
    ),
}


@pytest.mark.parametrize("make_op", NO_DATA_COLUMN_OPS.values(), ids=NO_DATA_COLUMN_OPS)
def test_selection_leaving_no_data_column_raises_alike_on_both_paths(
    make_op: Callable[[], StaticOutputOperatorPod],
) -> None:
    """A stream needs a data column: both paths refuse a result without one.

    The sync path raises when the operator is applied, ``op(stream)``; the async
    path on the first row, with the same error. Before, the sync path raised only
    when the rows were read and the async path emitted rows with empty ``Data``.
    """
    source = source_b(nested=False)
    with pytest.raises(InputValidationError, match="no data column") as sync_error:
        _ = make_op()(source)
    with pytest.raises(InputValidationError, match="no data column") as async_error:
        _ = async_rows(make_op(), source)
    assert str(async_error.value) == str(sync_error.value)


def test_selection_leaving_only_meta_columns_raises() -> None:
    """A raw stream's ``__`` columns are not data: they are not carried (ITL-1080)."""
    source = _with_meta(source_b(nested=False), _meta_columns("m", 3))
    op = DropDataColumns(["i32", "u8", "f32", "ls"])
    with pytest.raises(InputValidationError, match="no data column"):
        _ = op(source)
    with pytest.raises(InputValidationError, match="no data column"):
        _ = async_rows(DropDataColumns(["i32", "u8", "f32", "ls"]), source)


# ── a tag named with the meta prefix (ITL-1080) ──────────────────────────────
#
# A ``__`` name is a meta column: a datagram keeps it apart from its tags, so a tag with
# such a name would stop being a tag on every path that rebuilds rows. No route may
# produce one.


def _table_with_meta_named_column() -> pa.Table:
    return pa.table(
        {
            "k": pa.array([1, 2], pa.int16()),
            "__g": pa.array([1, 1], pa.int8()),
            "x": pa.array([3, 4], pa.int8()),
        }
    )


def test_a_stream_refuses_a_tag_named_with_the_meta_prefix() -> None:
    with pytest.raises(InputValidationError, match="'__g'.*reserved for meta"):
        _ = ArrowTableStream(_table_with_meta_named_column(), tag_columns=["k", "__g"])


def test_a_source_refuses_a_tag_named_with_the_meta_prefix() -> None:
    """Not "tag column not found": the source would drop the meta column first."""
    with pytest.raises(InputValidationError, match="'__g'.*reserved for meta"):
        _ = ArrowTableSource(
            _table_with_meta_named_column(),
            tag_columns=["k", "__g"],
            source_id="s",
            tag_only_columns=True,
        )


def test_map_tags_refuses_a_meta_named_target() -> None:
    """Refused when built, so neither path nor the prediction can produce one."""
    with pytest.raises(InputValidationError, match="'__t'.*reserved for meta"):
        _ = MapTags({"ta": "__t"})


def test_join_keeps_a_tag_and_drops_the_data_meta_columns() -> None:
    """Join drops only data meta columns; a tag is never one (it once dropped by prefix).

    A stream with a ``__`` tag cannot be built, so the one case left is data meta
    next to ordinary tags: the tags all survive, the meta columns do not.
    """
    left = _with_meta(source_a(), _meta_columns("m", 3))
    stream = Join()(left, source_b(nested=False))
    tag_keys, data_keys = stream.keys()
    assert set(tag_keys) == {"k", "ta"}
    assert not [name for name in data_keys if name.startswith("__")]
    assert not [
        name for name in stream.as_table(all_info=True).column_names if "__m" in name
    ]


def test_map_data_does_not_rename_a_meta_column_into_data() -> None:
    """A raw stream's ``__`` column is meta: ``MapData`` renames it on neither path.

    The sync path used to build its renames from ``keys()``, which on a raw stream
    lists ``__`` columns, so the meta value reached a data column (CodeRabbit, #369).
    """
    source = _with_meta(source_a(), _meta_columns("m", 3))
    expected = sync_rows(MapData({"__m_i8": "renamed"}, strict=False), source)
    actual = async_rows(MapData({"__m_i8": "renamed"}, strict=False), source)
    for rows in (expected, actual):
        for _, data in rows:
            assert "renamed" not in data.keys()
    assert_equivalent(expected, actual)
    op = MapData({"__m_i8": "renamed"}, strict=False)
    predicted = op.output_schema(source)
    assert "renamed" not in predicted[1]
    # Non-public on purpose: a prediction is verified against the static result.
    assert predicted == op.static_process(source).output_schema()


def test_map_data_meta_source_does_not_collide() -> None:
    """A meta source is not a rename source, so it cannot collide with a data column."""
    source = _with_meta(source_b(nested=False), _meta_columns("m", 3))
    op = MapData({"__m_i8": "i32", "u8": "v8"}, strict=False)
    expected = sync_rows(op, source)
    actual = async_rows(MapData({"__m_i8": "i32", "u8": "v8"}, strict=False), source)
    for _, data in expected:
        assert set(data.keys()) == {"i32", "v8", "f32", "ls"}
    assert_equivalent(expected, actual)


@pytest.mark.parametrize(
    "name_map",
    [{"absent": "a"}, {"__m_i8": "renamed"}],
    ids=["absent_source", "meta_source"],
)
def test_map_data_dropping_every_data_column_raises_alike(
    name_map: dict[str, str],
) -> None:
    """``drop_unmapped`` with no applicable source would leave no data column.

    Before, both paths kept every data column while the prediction listed none.
    """
    source = _with_meta(source_b(nested=False), _meta_columns("m", 3))
    with pytest.raises(InputValidationError, match="no data column") as sync_error:
        _ = MapData(name_map, drop_unmapped=True, strict=False)(source)
    with pytest.raises(InputValidationError, match="no data column") as async_error:
        _ = async_rows(MapData(name_map, drop_unmapped=True, strict=False), source)
    assert str(async_error.value) == str(sync_error.value)


def test_map_tags_dropping_every_tag_agrees_on_both_paths() -> None:
    """``MapTags`` with ``drop_unmapped`` and no applicable source drops every tag.

    A stream may have no tags, so this is not an error. Before, the async path kept
    every tag while the sync path and the prediction dropped them.
    """
    source = source_a()
    op = MapTags({"absent": "a"}, drop_unmapped=True, strict=False)
    expected = sync_rows(op, source)
    actual = async_rows(
        MapTags({"absent": "a"}, drop_unmapped=True, strict=False), source
    )
    assert op.output_schema(source)[0] == {}
    for rows in (expected, actual):
        assert len(rows) == 3
        for tag, _ in rows:
            assert tag.keys() == ()
    for (tag, data), (sync_tag, sync_data) in zip(actual, expected):
        assert data.content_hash() == sync_data.content_hash()
        assert list(tag.system_tags().items()) == list(sync_tag.system_tags().items())


def test_map_data_refuses_a_meta_named_target() -> None:
    """A data column never gets a meta column's name: refused when built."""
    with pytest.raises(InputValidationError, match="'__x'.*reserved for meta"):
        _ = MapData({"i8": "__x"})


def test_semijoin_does_not_match_on_a_meta_column() -> None:
    """A ``__`` column both raw inputs carry is not a match key, on either path."""
    left = _with_meta(source_c(), {"__shared": pa.array([1, 2, 3], pa.int8())})
    right = _with_meta(
        source_b(nested=False), {"__shared": pa.array([9, 9, 9], pa.int8())}
    )
    expected = sync_rows(SemiJoin(), left, right)
    op = SemiJoin()
    _ = op(left, right)  # records the common keys, as an operator node does
    actual = async_rows(op, left, right)
    assert len(expected) == len(actual) == 3
    assert_equivalent(expected, actual)


def test_without_meta_fields_keeps_optional_fields() -> None:
    """Dropping the meta fields leaves the optionality of the others (CodeRabbit, #369)."""
    from orcapod.core.operators.meta_columns import without_meta_fields
    from orcapod.types import Schema

    schema = Schema(
        {"x": int, "y": int, "__note": str}, optional_fields={"x", "__note"}
    )
    kept = without_meta_fields(schema)
    assert dict(kept) == {"x": int, "y": int}
    assert kept.optional_fields == frozenset({"x"})


@pytest.mark.parametrize(
    "make_op",
    [
        lambda: SelectDataColumns(["i32", "__note"]),
        lambda: DropDataColumns(["__note"]),
    ],
    ids=["select", "drop"],
)
def test_strict_selection_naming_a_meta_column_raises_alike(
    make_op: Callable[[], StaticOutputOperatorPod],
) -> None:
    """A raw stream's ``__`` column is not a data column for a strict selection.

    The sync path found it in ``keys()``; the async path, whose ``Data`` keeps it as
    meta, reported it missing (CodeRabbit, #369). Both now report it missing.
    """
    source = _with_meta(
        source_b(nested=False), {"__note": pa.array(["a", "b", "c"], pa.string())}
    )
    with pytest.raises(
        InputValidationError, match="Missing data columns"
    ) as sync_error:
        _ = make_op()(source)
    with pytest.raises(
        InputValidationError, match="Missing data columns"
    ) as async_error:
        _ = async_rows(make_op(), source)
    assert str(async_error.value) == str(sync_error.value)


# ── source-info token columns keep the pipeline's type (ITL-1491) ───────────

_TOKENS = pa.large_list(pa.large_string())
_TOKEN_LISTS = pa.large_list(_TOKENS)
_FIXED_TOKENS = pa.list_(pa.large_string(), 2)
# Per layout: the token column of ``a`` and of ``b``, each with values that show
# fewer list levels than the column has, a null inside a list, or a type no value
# gives. A token with a list layer is never null itself, and its data column has
# the same list layers (the token-shape rule): ``_token_stream`` shapes the data.
_TOKEN_LAYOUTS: dict[str, dict[str, tuple[list[Any], pa.DataType]]] = {
    "one_level": {
        "a": ([[None], [], ["s::0::a", None]], _TOKENS),
        "b": ([[], ["u", "v"], [None, None]], _TOKENS),
    },
    "two_levels": {
        "a": ([[[None]], [[]], [["a"], []]], _TOKEN_LISTS),
        "b": ([[[]], [[None], []], [[None, "c"]]], _TOKEN_LISTS),
    },
    "fixed_size_and_strings": {
        "a": ([["p", "q"], ["r", "s"], ["t", "u"]], _FIXED_TOKENS),
        "b": (["s::0::b", None, "s::2::b"], pa.large_string()),
    },
}
_TOKEN_TAG_ORDERS = {"g_then_k": ("g", "k"), "k_then_g": ("k", "g")}
_MERGE_RIGHT_FIRST_TOKENS: dict[str, list[Any]] = {
    "one_level": ["right"],
    "two_levels": [["right"]],
    "fixed_size_and_strings": ["right", "right"],
}


def _token_stream(
    layout: str,
    tags: Sequence[str],
    data: Sequence[str] = ("a", "b"),
    source_id: str = "t",
    *,
    first_token: list[Any] | None = None,
) -> ArrowTableStream:
    """Three rows, two tags and two data columns, with the layout's token columns.

    The stream is a source's table (so it has the source's system tags) whose
    ``_source_*`` columns are replaced; ``data`` renames the two data columns.
    ``first_token`` overrides the first row's token in the first data column.
    """
    from tests.token_shapes import with_token_column

    first, second = data
    columns = {
        "g": pa.array(["m", "m", "n"], pa.large_string()),
        "k": pa.array([1, 2, 1], pa.int64()),
        first: pa.array([10, 20, 30], pa.int64()),
        second: pa.array([0.5, 1.5, 2.5], pa.float64()),
    }
    names = [*tags, first, second]
    source = ArrowTableSource(
        pa.table({name: columns[name] for name in names}),
        tag_columns=list(tags),
        tag_only_columns=True,
        source_id=source_id,
    )
    table = source.as_table(columns={"source": True, "system_tags": True})
    for name, (values, kind) in zip(data, _TOKEN_LAYOUTS[layout].values()):
        if name == first and first_token is not None:
            values = [first_token, *values[1:]]
        table = with_token_column(table, name, values, kind)
    return ArrowTableStream(table, tag_columns=list(tags))


def _listed(kind: pa.DataType, levels: int) -> pa.DataType:
    """``kind`` under ``levels`` more list levels."""
    for _ in range(levels):
        kind = pa.large_list(kind)
    return kind


# The operator, its inputs' data names, and the list levels it adds to a token column.
_TOKEN_OPERATORS: dict[
    str, tuple[Callable[[], StaticOutputOperatorPod], tuple[tuple[str, str], ...], int]
] = {
    "select": (lambda: SelectDataColumns(["a"]), (("a", "b"),), 0),
    "map_data": (lambda: MapData({"a": "a", "b": "b"}), (("a", "b"),), 0),
    "join": (Join, (("a", "b"), ("c", "d")), 0),
    "semi_join": (SemiJoin, (("a", "b"), ("c", "d")), 0),
    "batch": (lambda: Batch(batch_size=2), (("a", "b"),), 1),
    "group_by": (lambda: GroupBy(by=["g"]), (("a", "b"),), 1),
    "merge_join": (MergeJoin, (("a", "b"), ("a", "b")), 1),
}


@pytest.mark.parametrize("tags", list(_TOKEN_TAG_ORDERS))
@pytest.mark.parametrize("layout", list(_TOKEN_LAYOUTS))
@pytest.mark.parametrize("operator", list(_TOKEN_OPERATORS))
def test_token_columns_keep_the_pipelines_type_on_both_paths(
    operator: str, layout: str, tags: str
) -> None:
    """A token column's type is the pipeline's on the sync and on the async path.

    The inputs' token columns are lists whose values show fewer levels than the
    column has, hold nulls, or are fixed-size lists: no value gives their type. Each
    operator here determines the output's token type from its input's: unchanged
    (select, map, ``Join`` and ``SemiJoin`` over plain tags) or one list level more
    (``Batch``, a non-key column under ``GroupBy``, a colliding column under
    ``MergeJoin``). The async path yields the sync path's rows, types, hashes and
    source info (ITL-1491: the async ``Join`` and the table built from rows typed
    each token again from its value, so a null token lost its column's type).
    """
    make_op, inputs, levels = _TOKEN_OPERATORS[operator]
    order = _TOKEN_TAG_ORDERS[tags]

    def sources() -> tuple[StreamProtocol, ...]:
        """Give the right MergeJoin operand a different token at (m, 1)."""
        return tuple(
            _token_stream(
                layout,
                order,
                data,
                source_id=f"t{index}",
                first_token=_MERGE_RIGHT_FIRST_TOKENS[layout]
                if operator == "merge_join" and index == 1
                else None,
            )
            for index, data in enumerate(inputs)
        )

    expected = sync_rows(make_op(), *sources())
    actual = async_rows(make_op(), *sources())
    assert expected
    assert_equivalent(expected, actual)
    assert_same_provenance(expected, actual)
    declared = {
        name: kind
        for data in inputs[: 1 if operator == "semi_join" else None]
        for name, (_, kind) in zip(data, _TOKEN_LAYOUTS[layout].values())
        if operator != "select" or name == "a"
    }
    input_tokens = dict(
        zip((("m", 1), ("m", 2), ("n", 1)), _TOKEN_LAYOUTS[layout]["a"][0], strict=True)
    )
    for rows in (expected, actual):
        for tag, data in rows:
            in_transit = data.as_table(columns={"source": True})
            if operator in ("select", "merge_join"):
                tags_by_name = tag.as_dict()
                key = (cast(str, tags_by_name["g"]), cast(int, tags_by_name["k"]))
                if operator == "select":
                    assert in_transit.column_names == ["a", "_source_a"]
                    assert in_transit["_source_a"].to_pylist() == [input_tokens[key]]
                elif key == ("m", 1):
                    assert in_transit["_source_a"].to_pylist() == [
                        [input_tokens[key], _MERGE_RIGHT_FIRST_TOKENS[layout]]
                    ]
            for_the_id = data.source_info_table()
            for name, kind in declared.items():
                column = f"_source_{name}"
                wanted = _listed(kind, levels)
                # In transit a token keeps its column's type, a null token too.
                assert in_transit.schema.field(column).type == wanted
                # For the instance id a null token is a ``large_string`` null.
                token = for_the_id.column(column)
                assert token.type == (pa.large_string() if token.null_count else wanted)
                assert token.to_pylist() == in_transit.column(column).to_pylist()


@pytest.mark.parametrize("layout", list(_TOKEN_LAYOUTS))
@pytest.mark.parametrize("operator", list(_TOKEN_OPERATORS))
def test_tag_order_changes_no_token_of_a_row(operator: str, layout: str) -> None:
    """The two tag orders give the same tokens and token types, row for row."""
    make_op, inputs, _ = _TOKEN_OPERATORS[operator]
    seen = []
    for order in _TOKEN_TAG_ORDERS.values():
        rows = async_rows(
            make_op(),
            *(
                _token_stream(layout, order, data, source_id=f"t{index}")
                for index, data in enumerate(inputs)
            ),
        )
        seen.append(
            sorted(
                (
                    repr(sorted(tag.as_dict().items(), key=repr)),
                    repr(
                        sorted(
                            (f.name, str(f.type), repr(c.to_pylist()))
                            for f, c in zip(
                                data.as_table(columns={"source": True}).schema,
                                data.as_table(columns={"source": True}).columns,
                            )
                            if f.name.startswith("_source_")
                        )
                    ),
                )
                for tag, data in rows
            )
        )
    assert seen[0] == seen[1]


def _revision_type_stream(
    source: str, revision: pa.Array[Any], *, distinct: bool = False
) -> ArrowTableStream:
    """A raw stream with two data-tags and a custom system-tag declaration."""
    columns = {
        "k": pa.array([1, 2]),
        "l": pa.array([3, 4]),
        "_tag_source_id": pa.array([source, source], pa.large_string()),
        "_tag_record_id": pa.array(["r1", "r2"], pa.large_string()),
        "_tag_revision": revision,
    }
    tags = ["k", "l"]
    if distinct:
        columns["extra"] = pa.array([9, 10])
        tags.append("extra")
    table = pa.Table.from_arrays(
        list(columns.values()),
        schema=pa.schema(
            pa.field(name, col.type, False) for name, col in columns.items()
        ),
    )
    return ArrowTableStream(table, tag_columns=tags, data_tags=["k", "l"])


def test_raw_stream_refuses_non_string_custom_system_tags() -> None:
    """An invalid custom tag is refused before its stream can reach a Join."""
    with pytest.raises(InputValidationError, match=r"_tag_revision.*string.*int64"):
        _ = _revision_type_stream("b", pa.array([7, 7], pa.int64()))


def test_non_tied_join_keeps_normalized_custom_system_tags() -> None:
    """Independent positions retain each source's values after string normalization."""
    left = _revision_type_stream("a", pa.array(["v", "v"], pa.large_string()))
    right = _revision_type_stream(
        "b", pa.array(["w", "w"], pa.string_view()), distinct=True
    )
    assert left.pipeline_hash() != right.pipeline_hash()
    for inputs in ((left, right), (right, left)):
        join = Join()
        result = join(*inputs)
        table = result.as_table(columns={"system_tags": True})
        fields = [
            field for field in table.schema if field.name.startswith("_tag_revision::")
        ]
        assert len(fields) == 2
        assert all(field.type == pa.large_string() for field in fields)
        assert sorted(table[field.name].to_pylist() for field in fields) == [
            ["v", "v"],
            ["w", "w"],
        ]
        assert_equivalent(list(result.iter_data()), async_rows(join, *inputs))
        kernel = StreamingJoin(join, inputs)
        emitted = [
            result_batch
            for index, operand in enumerate(inputs)
            for batch in operand.as_table(columns=TRANSPORT_COLUMNS).to_batches()
            for result_batch in kernel.push(index, batch)
        ]
        emitted.extend(
            batch for index in range(len(inputs)) for batch in kernel.close(index)
        )
        batched = pa.Table.from_batches(emitted).select(table.column_names)
        assert batched.sort_by("k").equals(table.sort_by("k"))


def _imported_record_id_diamond(
    record_format: str, *, nominated: bool, mixed: bool = False
) -> tuple[StreamProtocol, StreamProtocol]:
    """Build structurally tied branches carrying imported source and record IDs."""
    from tests.test_hashing.golden.cases import tied_join_sources

    root = cast(StreamProtocol, tied_join_sources()[0])
    source_name = next(
        name
        for name in root.keys(columns={"system_tags": True})[0]
        if name.startswith("_tag_source_id::")
    )
    prefix = "" if nominated else "_tag_"
    digest = source_name.split("::")[1]
    names = (f"{prefix}source_id::{digest}", f"{prefix}record_id::{digest}")
    inputs = []
    for index, owner in enumerate("0abcz", 1):
        record = record_format.format(
            s=index if record_format.startswith("row_0") else owner
        )
        values = [
            {"k": 1, "l": 3, names[0]: f"arrow_table_v1:{owner}", names[1]: record}
        ]
        if mixed:
            values.append(
                {"k": 2, "l": 4, names[0]: f"arrow_table_v1:{owner}", names[1]: "row_1"}
            )
        table = pa.Table.from_pylist(
            values,
            schema=pa.schema(
                [
                    pa.field("k", pa.int64(), False),
                    pa.field("l", pa.int64(), False),
                    *(pa.field(name, pa.large_string(), False) for name in names),
                ]
            ),
        )
        inputs.append(
            ArrowTableStream(
                table,
                tag_columns=["k", "l"],
                data_tags=["k", "l"],
                system_tag_columns=names if nominated else (),
            )
        )
    shared, a, b, c, z = inputs
    tied = (Join()(shared, a, z), Join()(shared, b, c))
    assert tied[0].pipeline_hash() == tied[1].pipeline_hash()
    return tied


# Entry IDs from origin/main at 813c5110 in both orders and all three modes.
@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("nominated", [False, True])
@pytest.mark.parametrize(
    ("record_format", "expected_id"),
    [
        (
            "upstream-key-{s}",
            "arrow_v1:000002619602fadbc4e9c4f8876d076490eff254d36eaf2bd14b7a69a231ee8eeaad67",
        ),
        (
            "row_0{s}",
            "arrow_v1:000002ee4ce206b1fc95d1a6d7938a7f333d9a35e6e74f499edc66fa6f68ce3a996a16",
        ),
        (
            "row_-1",
            "arrow_v1:000002757017d33839deb8fe4e02ee767b6b6cc9a2f049cb265f553c815a3c71647d17",
        ),
        (
            '{{"key": "{s}"}}',
            "arrow_v1:0000028300a6d3627e01f4c9ce6357d14fc974496c3b956fa103e3e98163b5d96da02f",
        ),
        (
            '{{"key":"{s}","key":"{s}"}}',
            "arrow_v1:000002aa6a7a9c9bb9919247d777b3e0bb3d5e21d9f1c45efc703ebcaabb7c3bac28ff",
        ),
        (
            '["{s}"]',
            "arrow_v1:000002b0b5d25b34e387ae370701538ff41cb0f825e2f1d52b4f8923fe75b29bf14a80",
        ),
        (
            '{{"key":["{s}"]}}',
            "arrow_v1:0000020ec7e92d7fd91dd2271949afff62a74207b96d414cc605491f0ddb10d183e17c",
        ),
        (
            '{{"key":null}}',
            "arrow_v1:00000280b9520e5f3709d374665909c01b47ee5a89fda7813b23f951ebca280cf1261c",
        ),
        (
            '{{"key":1.5}}',
            "arrow_v1:0000026fe73022d88a32a6d3e989c97262b1175dcbb74fafa0a0893186180e526cfc69",
        ),
        (
            '{{"key":18446744073709551616}}',
            "arrow_v1:00000255079a7005ff26346e80791eef68ef4995f9f1ea8794ddc5d52f58ead1013bc6",
        ),
        (
            "{{}}",
            "arrow_v1:00000280ad810da61ecfccefdeeaed1b53fc20d8547d6f86a3c9fbcfedb470804c0ec7",
        ),
        (
            "",
            "arrow_v1:000002fcb499f2bbed7282b89ba7b55279b975fd7983de52e9d7c3e4eb9f973a41517b",
        ),
    ],
)
def test_tied_imported_record_ids_keep_main_order(
    mode: str, reverse: bool, nominated: bool, record_format: str, expected_id: str
) -> None:
    """A real root digest in imported field names cannot certify foreign row IDs."""
    tied = _imported_record_id_diamond(record_format, nominated=nominated)
    table, rows = _tied_join_outputs(mode, Join(), tied[::-1] if reverse else tied)
    for position, owners in enumerate(("0ac", "0bz")):
        source_names = sorted(
            name
            for name in table.column_names
            if name.startswith("_tag_source_id::") and name.endswith(f":{position}")
        )
        assert [table[name][0].as_py() for name in source_names] == [
            f"arrow_table_v1:{owner}" for owner in owners
        ]
    hasher = get_default_arrow_hasher()
    assert [entry_id(hasher, tag, data).to_string() for tag, data in rows] == [
        expected_id
    ]


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
def test_tied_imported_record_ids_are_checked_per_row(mode: str, reverse: bool) -> None:
    """A foreign ID uses legacy ordering regardless of the rows sent beside it."""
    tied = _imported_record_id_diamond("upstream-key-{s}", nominated=True, mixed=True)
    _, rows = _tied_join_outputs(mode, Join(), tied[::-1] if reverse else tied)
    hasher = get_default_arrow_hasher()
    # The first row keeps its main entry ID. The second has canonical positional IDs
    # and keeps the certified branch ordering pinned by the generated diamond.
    assert {
        tag.as_dict()["k"]: entry_id(hasher, tag, data).to_string()
        for tag, data in rows
    } == {
        1: "arrow_v1:000002619602fadbc4e9c4f8876d076490eff254d36eaf2bd14b7a69a231ee8eeaad67",
        2: "arrow_v1:0000028a9b6e40369d0350a8b84ec071cd267d2ea581c8055bfa1e0ed55bc914af175d",
    }


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse_inner", [False, True])
@pytest.mark.parametrize("reverse_outer", [False, True])
def test_tied_join_diamond_keeps_branch_provenance(
    mode: str, reverse_inner: bool, reverse_outer: bool
) -> None:
    """Each position receives the source IDs of one intact branch on every path."""
    from tests.test_hashing.golden.cases import tied_join_sources

    shared, a, b, c, z = tied_join_sources()
    left = (shared, a, z)
    right = (shared, b, c)
    if reverse_inner:
        left, right = left[::-1], right[::-1]
    inputs = (Join()(*left), Join()(*right))
    assert inputs[0].pipeline_hash() == inputs[1].pipeline_hash()
    assert inputs[0].content_hash() != inputs[1].content_hash()
    if reverse_outer:
        inputs = inputs[::-1]

    table, rows = _tied_join_outputs(mode, Join(), inputs)
    for position, bundle in enumerate((("0", "a", "z"), ("0", "b", "c"))):
        names = sorted(
            name
            for name in table.column_names
            if name.startswith("_tag_source_id") and name.endswith(f":{position}")
        )
        expected = tuple(f"arrow_table_v1:{source}" for source in bundle)
        assert tuple(table[name][0].as_py() for name in names) == expected
        assert tuple(table[name][1].as_py() for name in names) == expected

    hasher = get_default_arrow_hasher()
    assert sorted(entry_id(hasher, tag, data).to_string() for tag, data in rows) == [
        "arrow_v1:0000028a9b6e40369d0350a8b84ec071cd267d2ea581c8055bfa1e0ed55bc914af175d",
        "arrow_v1:000002b6ad095086966d207ea3cef12b1a3cf55f699ab2ad59a19a5d3f2c2bf8bd3019",
    ]


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("project", "expected_ids"),
    [
        (
            False,
            (
                "arrow_v1:0000020a47eacf58a7a37caf8874c190dfe2980dfb0c9b7d7a42b2ce4802b2319126a9",
                "arrow_v1:0000024e180f9f35b1de2e02b372f336fc7ca7eec6414d96c261189e6765c4fdd7b0c0",
            ),
        ),
        (
            True,
            (
                "arrow_v1:00000237297c60cf4150825547b98bb04296edd83dde80f50e459c1dc3f333b2c6727d",
                "arrow_v1:000002286a03bed0181fd1dafb9490f9f80b9b0d6702944a5b3560cab8c6079adb6d4c",
            ),
        ),
    ],
)
def test_tied_source_with_one_custom_tag_keeps_main_positions(
    mode: str, reverse: bool, project: bool, expected_ids: tuple[str, str]
) -> None:
    """A sole custom tag keeps its input position, including through projection."""
    base = pa.Table.from_arrays(
        [pa.array([1, 2]), pa.array([3, 4])],
        schema=pa.schema(
            [pa.field("k", pa.int64(), False), pa.field("l", pa.int64(), False)]
        ),
    )
    with_revision = base.append_column(
        pa.field("revision", pa.large_string(), False),
        pa.array(["the revision"] * 2, type=pa.large_string()),
    )
    z = ArrowTableSource(
        with_revision,
        tag_columns=["k", "l"],
        system_tag_columns=["revision"],
        source_id="z",
    )
    az = ArrowTableSource(base, tag_columns=["k", "l"], source_id="az")
    operands: list[StreamProtocol] = [
        operand.select_data_columns(["k", "l"]) if project else operand
        for operand in (z, az)
    ]
    assert operands[0].pipeline_hash() == operands[1].pipeline_hash()
    digest = operands[0].pipeline_hash().to_hex()
    actual, rows = _tied_join_outputs(
        mode, Join(), operands[::-1] if reverse else operands, projected=project
    )
    assert [
        name for name in actual.column_names if name.startswith("_tag_revision")
    ] == [f"_tag_revision::{digest}:{int(reverse)}"]
    tag, data = next(row for row in rows if row[0]["k"] == 1)
    assert (
        entry_id(get_default_arrow_hasher(), tag, data).to_string()
        == expected_ids[reverse]
    )


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("suffix", ["", "::alias", "::" + "a" * 64])
def test_tied_raw_ids_with_quotes_keep_main_lexical_order(
    mode: str, reverse: bool, suffix: str
) -> None:
    """Bare and raw qualified IDs sort lexically even when repr uses different quotes."""
    source_name, record_name = "_tag_source_id" + suffix, "_tag_record_id" + suffix
    inputs = []
    for source in ("a", "a'"):
        table = pa.Table.from_arrays(
            [
                pa.array([1, 2]),
                pa.array([3, 4]),
                pa.array([source] * 2, pa.large_string()),
                pa.array(["r1", "r2"], pa.large_string()),
            ],
            schema=pa.schema(
                [
                    pa.field("k", pa.int64(), False),
                    pa.field("l", pa.int64(), False),
                    pa.field(source_name, pa.large_string(), False),
                    pa.field(record_name, pa.large_string(), False),
                ]
            ),
        )
        inputs.append(
            ArrowTableStream(table, tag_columns=["k", "l"], data_tags=["k", "l"])
        )
    assert inputs[0].pipeline_hash() == inputs[1].pipeline_hash()
    digest = inputs[0].pipeline_hash().to_hex()
    table, rows = _tied_join_outputs(mode, Join(), inputs[::-1] if reverse else inputs)
    assert table[f"{source_name}::{digest}:0"].to_pylist() == ["a"] * 2
    assert table[f"{source_name}::{digest}:1"].to_pylist() == ["a'"] * 2
    if not suffix:
        tag, data = next(row for row in rows if row[0]["k"] == 2)
        assert entry_id(get_default_arrow_hasher(), tag, data).to_string() == (
            "arrow_v1:000002645ec44505dfa9f3f944e50db4db74d0b91a155fc4af600995d44c414ac3b414"
        )


@pytest.mark.parametrize("operator", ["group", "batch"])
@pytest.mark.parametrize("value", [None, "r"])
@pytest.mark.parametrize("suffix", ["abcd:0", "ordinary"])
def test_aggregate_channel_validates_custom_system_tag(
    operator: str, value: str | None, suffix: str
) -> None:
    """Keep main's validation for public datagrams passed through row channels."""

    async def run() -> list[Row]:
        name = f"_tag_revision::{suffix}"
        tag = Tag(
            pa.Table.from_arrays(
                [pa.array([1]), pa.array([value], pa.large_string())],
                schema=pa.schema(
                    [
                        pa.field("k", pa.int64(), False),
                        pa.field(name, pa.large_string()),
                    ]
                ),
            )
        )
        incoming: Channel[Row] = Channel(buffer_size=2)
        outgoing: Channel[Row] = Channel(buffer_size=2)
        await incoming.writer.send((tag, Data({"x": 7})))
        await incoming.writer.close()
        aggregation = GroupBy(by=["k"]) if operator == "group" else Batch(batch_size=1)
        digest = ArrowTableStream(
            pa.table({"k": [1], "x": [7]}), tag_columns=["k"]
        ).pipeline_hash()
        await aggregation.async_execute(
            [incoming.reader],
            outgoing.writer,
            input_pipeline_hashes=[digest],
        )
        return await outgoing.reader.collect()

    if value is None:
        with pytest.raises(InputValidationError) as error:
            asyncio.run(run())
        assert (
            str(error.value)
            == f"System-tag column '_tag_revision::{suffix}' contains null values."
        )
    else:
        [(tag, data)] = asyncio.run(run())
        folded = tag.system_tags()
        assert len(folded) == 1
        assert next(iter(folded)).startswith(f"_tag_revision::{suffix}::")
        assert isinstance(next(iter(folded.values())), str)
        assert data["x"] == [7]


@pytest.mark.parametrize("aggregate", ["none", "group", "batch"])
def test_three_tied_join_bundles_keep_nested_and_folded_ids(aggregate: str) -> None:
    """Sort the three intact branches even when two are joined before the third."""
    from tests.test_hashing.golden.cases import tied_join_sources

    shared, a, b, c, z = tied_join_sources()
    branches: list[StreamProtocol] = [
        Join()(shared, a, z),
        Join()(shared, b, c),
        Join()(shared, a, c),
    ]
    inputs: list[StreamProtocol] = branches
    if aggregate == "group":
        inputs = [GroupBy(by=["k", "l"])(stream) for stream in branches]
    elif aggregate == "batch":
        inputs = [Batch(batch_size=1)(stream) for stream in branches]
    columns = {"system_tags": True}
    digest = inputs[0].pipeline_hash().to_hex()
    assert all(stream.pipeline_hash().to_hex() == digest for stream in inputs)

    def sorted_rows(table: pa.Table) -> list[dict[str, Any]]:
        """Sort scalar and list-valued keys for the test's comparable rows."""
        return sorted(table.to_pylist(), key=lambda row: row["k"])

    tables = [stream.as_table(columns=columns) for stream in inputs]
    pairs = [
        (name, name.replace("_tag_source_id", "_tag_record_id", 1))
        for name in sorted(tables[0].column_names)
        if name.startswith("_tag_source_id")
    ]
    provenance = [name for pair in pairs for name in pair]
    input_rows = [
        [tuple(row[name] for name in provenance) for row in sorted_rows(table)]
        for table in tables
    ]
    output_names = [
        f"{name}::{digest}:{position}"
        for position in range(len(inputs))
        for name in provenance
    ]
    expected = [
        dict(zip(output_names, itertools.chain.from_iterable(sorted(row)), strict=True))
        for row in zip(*input_rows, strict=True)
    ]
    hasher = get_default_arrow_hasher()
    _, reference = _tied_join_outputs("sync", Join(), inputs)
    expected_ids = {entry_id(hasher, tag, data) for tag, data in reference}
    for order in itertools.permutations(inputs):
        for mode in ("sync", "rows", "batches"):
            table, rows = _tied_join_outputs(mode, Join(), order, projected=True)
            assert [
                {name: row[name] for name in output_names} for row in sorted_rows(table)
            ] == expected
            assert {entry_id(hasher, tag, data) for tag, data in rows} == expected_ids


@pytest.mark.parametrize("empty_third", [False, True])
def test_tied_join_row_channel_refuses_incompatible_custom_types(
    empty_third: bool,
) -> None:
    """A shared custom tag with incompatible Arrow types is refused before matching."""

    async def run() -> None:
        incoming: list[Channel[Row]] = [Channel(buffer_size=2), Channel(buffer_size=2)]
        outgoing: Channel[Row] = Channel(buffer_size=2)
        for k, value, channel in zip((1, 2), ("r", 7), incoming, strict=True):
            tag = Tag(pa.table({"k": [k], "l": [k], "_tag_revision": [value]}))
            await channel.writer.send((tag, Data({"x": 7})))
            await channel.writer.close()
        if empty_third:
            empty: Channel[Row] = Channel(buffer_size=2)
            await empty.writer.close()
            incoming.append(empty)
        digest = ArrowTableStream(
            pa.table({"k": [1], "l": [1], "x": [7]}), tag_columns=["k", "l"]
        ).pipeline_hash()
        await Join().async_execute(
            [channel.reader for channel in incoming],
            outgoing.writer,
            input_pipeline_hashes=[digest] * len(incoming),
        )

    with pytest.raises(
        InputValidationError,
        match=r"_tag_revision.*incompatible Arrow types.*int64.*large_string",
    ):
        asyncio.run(run())


@pytest.mark.parametrize("mode", ["sync", "rows", "batches"])
def test_tied_join_checks_empty_input_system_tag_declarations(
    mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shared tag's type is checked even when the operand declaring it is empty."""
    populated = _revision_type_stream("a", pa.array(["v", "v"], pa.large_string()))
    table = populated.as_table(columns={"system_tags": True}).slice(0, 0)
    empty = ArrowTableStream(table, tag_columns=["k", "l"], data_tags=["k", "l"])
    schema = empty.arrow_schema()
    declared = schema.set(
        schema.get_field_index("_tag_revision"), pa.field("_tag_revision", pa.int64())
    )
    # Raw table streams require text tags. Emulate the Arrow schema handed in by a
    # channel producer that declares a different type and has no rows to sample.
    monkeypatch.setattr(empty, "arrow_schema", lambda: declared)
    other = _revision_type_stream("b", pa.array(["w", "w"], pa.large_string()))
    digest = populated.pipeline_hash()
    assert empty.pipeline_hash() == other.pipeline_hash() == digest

    async def run_rows(inputs: Sequence[StreamProtocol]) -> None:
        incoming: list[Channel[Row]] = [Channel(buffer_size=2) for _ in inputs]
        outgoing: Channel[Row] = Channel(buffer_size=2)
        await Join().async_execute(
            [
                _InputTap(channel.reader, stream)
                for channel, stream in zip(incoming, inputs, strict=True)
            ],
            outgoing.writer,
            input_pipeline_hashes=[digest] * len(inputs),
        )

    for inputs in itertools.permutations((populated, empty, other)):
        with pytest.raises(
            InputValidationError,
            match=r"_tag_revision.*incompatible Arrow types.*int64.*large_string",
        ):
            if mode == "rows":
                asyncio.run(asyncio.wait_for(run_rows(inputs), timeout=4))
            else:
                _ = _tied_join_outputs(mode, Join(), inputs)
