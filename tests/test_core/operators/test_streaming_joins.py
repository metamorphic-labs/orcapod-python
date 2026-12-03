"""Streaming join kernels give the sync join's rows, whatever the batches and arrivals.

ITL-1362 (ITL-1347, stage 5): the streaming kernels of ``Join``, ``MergeJoin`` and
``SemiJoin`` (``core/operators/streaming_joins``: symmetric hash joins over Arrow record
batches) are exercised here directly, through ``push()`` and ``close()``, before they
are wired into job execution. Row order is not a result on the async path (developer,
November 22, 2026), so a kernel must give the rows of the operator's sync
``static_process`` over the same inputs as a multiset, with the same columns and Arrow
types.

The oracle is the sync operator over its inputs as a job's edges carry them: each input
rebuilt from its rows (``StaticOutputOperatorPod._materialize_upstream``, the row-built
form F of the ITL-1347 spec, where a ``null`` column is ``large_string``). These tests
feed each kernel those inputs' transport tables cut into batches of random sizes (empty
and one-row batches included), in random interleavings of the inputs and of their ends,
and compare.

Source-info flags are compared directly. The system tags can be opened to nullable
for transport, so their observed nulls are compared over the complete table.
"""

from __future__ import annotations

import itertools
import random
import re
import struct
import warnings
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from orcapod.core.operators import Join, MergeJoin, SemiJoin
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.core.operators.streaming_joins import (
    TRANSPORT_COLUMNS,
    StreamingJoin,
    StreamingJoinKernel,
    StreamingMergeJoin,
    StreamingSemiJoin,
)
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams import ArrowTableStream
from orcapod.errors import InputValidationError
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.system_constants import constants

from .several_items import MAIN, MIXED, P, PLAIN, Q, R, DATA_TAGS, Arrangement
from .several_items import DATA_FIRST_REVERSED, INTERLEAVED, TAGS_FIRST, Spec
from .several_items import make_source

# How each source presents its columns besides its tag roles: the declared tag order,
# tags first; the reversed tag order, data first in reverse; tags and data interleaved.
VARIANTS = (
    "declared/tags_first",
    "reversed/data_first_reversed",
    "declared/interleaved",
)


def _arranged(spec: Spec, variant: str, roles: str) -> ArrowTableSource:
    """``spec`` as a source in one of ``VARIANTS``, with the given tag roles."""
    order, layout = variant.split("/")
    tags = spec.tags if order == "declared" else tuple(reversed(spec.tags))
    layouts = {
        "tags_first": TAGS_FIRST,
        "data_first_reversed": DATA_FIRST_REVERSED,
        "interleaved": INTERLEAVED,
    }
    return make_source(spec, Arrangement(tags, layouts[layout], roles))


SEEDS = range(12)
# Batch sizes drawn for the cuts: empty and one-row batches included.
SIZES = (0, 1, 1, 2, 3, 5, 64)


@pytest.fixture(autouse=True)
def _quiet_provisional() -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        yield


def _transport(stream: StreamProtocol) -> pa.Table:
    """A stream's transport columns."""
    return stream.as_table(columns=TRANSPORT_COLUMNS)


def _row_built(stream: StreamProtocol, *, zero_rows: bool = False) -> StreamProtocol:
    """``stream`` as an operator in a job reads it: rebuilt from its rows (form F)."""
    return StaticOutputOperatorPod._materialize_upstream(  # pyright: ignore[reportPrivateUsage]  # the oracle
        list(stream.iter_data()), stream, zero_rows=zero_rows
    )


def _sent(stream: StreamProtocol) -> pa.Table:
    """An input's rows as the channel layer sends them: the row-built transport table."""
    return _transport(_row_built(stream))


def _cut(table: pa.Table, rng: random.Random) -> list[pa.RecordBatch]:
    """``table`` as record batches of random sizes, in order."""
    batches: list[pa.RecordBatch] = []
    start = 0
    while start < table.num_rows:
        size = rng.choice(SIZES)
        if size == 0:
            batches.append(
                pa.record_batch(
                    [pa.array([], field.type) for field in table.schema],
                    schema=table.schema,
                )
            )
        else:
            batches.extend(table.slice(start, size).combine_chunks().to_batches())
        start += size
    return batches


def _arrivals(
    tables: Sequence[pa.Table], rng: random.Random
) -> list[tuple[int, pa.RecordBatch | None]]:
    """A random interleaving of every input's batches, each input closing after its last.

    ``None`` stands for an input's end.
    """
    queues = [[*_cut(table, rng), None] for table in tables]
    events: list[tuple[int, pa.RecordBatch | None]] = []
    while any(queues):
        index = rng.choice([i for i, queue in enumerate(queues) if queue])
        events.append((index, queues[index].pop(0)))
    return events


def _run(
    kernel: StreamingJoinKernel, events: Sequence[tuple[int, pa.RecordBatch | None]]
) -> list[pa.RecordBatch]:
    out: list[pa.RecordBatch] = []
    for index, batch in events:
        out.extend(kernel.close(index) if batch is None else kernel.push(index, batch))
    return out


def _value(value: Any) -> Any:
    """A value in a form that compares bit for bit (floats by their bits)."""
    if isinstance(value, float):
        return ("float", struct.pack("<d", value).hex())
    if isinstance(value, list):
        return tuple(_value(item) for item in value)
    if isinstance(value, dict):
        return tuple((key, _value(item)) for key, item in value.items())
    return value


def _integer_type(arrow_type: pa.DataType) -> pa.DataType:
    """``arrow_type`` with every temporal type, at any depth, as its integer storage."""
    types = pa.types
    if (
        types.is_timestamp(arrow_type)
        or types.is_time64(arrow_type)
        or types.is_duration(arrow_type)
        or types.is_date64(arrow_type)
    ):
        return pa.int64()
    if types.is_time32(arrow_type) or types.is_date32(arrow_type):
        return pa.int32()
    if types.is_large_list(arrow_type) or types.is_list(arrow_type):
        item = arrow_type.value_field
        inner = item.with_type(_integer_type(item.type))
        return (
            pa.large_list(inner) if types.is_large_list(arrow_type) else pa.list_(inner)
        )
    if types.is_fixed_size_list(arrow_type):
        item = arrow_type.value_field
        return pa.list_(item.with_type(_integer_type(item.type)), arrow_type.list_size)
    if types.is_struct(arrow_type):
        return pa.struct(
            [field.with_type(_integer_type(field.type)) for field in arrow_type]
        )
    return arrow_type


def _exact(column: pa.ChunkedArray[Any]) -> pa.ChunkedArray[Any]:
    """A column with its temporal values, at any depth, as their integer storage.

    Python values drop nanoseconds, so a temporal value is compared as its integer.
    """
    target = _integer_type(column.type)
    return column if target == column.type else column.cast(target)


def _rows(table: pa.Table) -> Counter[tuple[Any, ...]]:
    """The rows as a multiset, every value compared exactly (floats by bits)."""
    names = sorted(table.column_names)
    exact = pa.table([_exact(table.column(name)) for name in names], names=names)
    return Counter(
        tuple(_value(row[name]) for name in names) for row in exact.to_pylist()
    )


def assert_same_fields(got: pa.Table, want: pa.Table) -> None:
    """Same columns, types, flags and metadata for every field."""
    assert sorted(got.column_names) == sorted(want.column_names)
    for field in want.schema:
        other = got.schema.field(field.name)
        assert other.equals(field, check_metadata=True), field.name


def test_field_oracle_refuses_different_nested_metadata() -> None:
    item = pa.field("token", pa.large_string(), metadata={b"origin": b"declared"})
    declared = pa.schema([pa.field("_source_x", pa.large_list(item))]).empty_table()
    changed = pa.schema(
        [pa.field("_source_x", pa.large_list(item.remove_metadata()))]
    ).empty_table()
    with pytest.raises(AssertionError, match="_source_x"):
        assert_same_fields(changed, declared)


def assert_same_rows(
    batches: Sequence[pa.RecordBatch], kernel: StreamingJoinKernel, expected: pa.Table
) -> None:
    """The emitted batches equal ``expected`` as a multiset, with its columns and types.

    With no batch, the kernel's own zero-row result stands for its output.
    """
    for batch in batches:
        assert batch.schema.names == list(kernel.output_columns)
        # One schema for every batch of the run, with nullable tokens.
        assert batch.schema.equals(batches[0].schema, check_metadata=True)
        for field in batch.schema:
            if field.name.startswith(constants.SOURCE_PREFIX):
                assert field.nullable, field.name
    got = (
        pa.Table.from_batches(batches)
        if batches
        else _transport(kernel.zero_row_result).select(list(kernel.output_columns))
    )
    assert_same_fields(got, expected)
    assert _rows(got.select(expected.column_names)) == _rows(expected)


def _check(
    make_kernel: Callable[[Sequence[StreamProtocol]], StreamingJoinKernel],
    sync: Callable[..., StreamProtocol],
    inputs: Sequence[StreamProtocol],
    seeds: Sequence[int] = SEEDS,
) -> None:
    """Check a kernel against its operator's sync path over the same inputs.

    The inputs are given to the oracle as a job's edges carry them, each rebuilt from
    its rows (``_row_built``), and to the kernel cut into batches of random sizes in
    random interleavings (one per seed). The kernel's constructor-time behaviour (its
    zero-row result, its output columns) is checked separately from the rows. The
    rows are compared as a multiset, with the oracle's columns and Arrow types: row
    order and column order are not results on the async path.

    Args:
        make_kernel: Builds the kernel from the input streams.
        sync: The operator's sync body (``static_process``).
        inputs: The input streams, in call order.
        seeds: The interleavings to run.
    """
    rebuilt = [_row_built(stream) for stream in inputs]
    expected = _transport(sync(*rebuilt))
    # The kernel's zero-row result is the sync operator's over the inputs rebuilt from
    # their rows with none kept.
    zero_rows = _transport(
        sync(*(_row_built(stream, zero_rows=True) for stream in inputs))
    )
    tables = [_transport(stream) for stream in rebuilt]
    for seed in seeds:
        kernel = make_kernel(inputs)
        assert_same_fields(_transport(kernel.zero_row_result), zero_rows)
        # Column order is not a result on the async path (developer, November 22,
        # 2026), so it is not compared with the sync result's. The kernel is
        # consistent with itself: its zero-row result lists ``output_columns`` in
        # order, and every emitted batch does too (``assert_same_rows``).
        assert (
            list(kernel.output_columns)
            == _transport(kernel.zero_row_result).column_names
        )
        batches = _run(kernel, _arrivals(tables, random.Random(seed)))
        assert_same_rows(batches, kernel, expected)
        assert kernel.held_rows == 0


# ---------------------------------------------------------------------------
# Inputs: keys of several types, with repeats, nulls, NaN and signed zeros
# ---------------------------------------------------------------------------

NAN = float("nan")
KEY_POOLS: dict[str, tuple[pa.DataType, list[Any]]] = {
    "int": (pa.int64(), [1, 2, 3, 2]),
    "nullable_int": (pa.int64(), [1, None, 2, None]),
    "string": (pa.large_string(), ["a", "b", "a", "c"]),
    "float": (pa.float64(), [0.0, -0.0, NAN, 1.5]),
    "decimal": (pa.decimal128(10, 2), [Decimal("1.10"), Decimal("2.00"), None]),
    "timestamp_tz": (
        pa.timestamp("us", tz="UTC"),
        [
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
        ],
    ),
    # Values that differ below a microsecond: compared as Arrow integers, never as
    # Python values (which drop nanoseconds).
    "time64_ns": (pa.time64("ns"), [1, 2, 1001, 2]),
    "timestamp_ns": (pa.timestamp("ns", tz="UTC"), [1, 2, 1001, 2, None]),
    "decimal256": (
        pa.decimal256(40, 2),
        [Decimal("1.10"), Decimal("-2.00"), None, Decimal("1.10")],
    ),
    # Top-level nulls: a null list, struct or decimal256 key matches nothing, as on the
    # sync path (a single-key Polars join would match two of them).
    "struct": (
        pa.struct([("a", pa.int64()), ("b", pa.large_string())]),
        [{"a": 1, "b": "x"}, {"a": 1, "b": "y"}, {"a": 2, "b": "x"}, None],
    ),
    "list": (pa.large_list(pa.int64()), [[1, 2], [2], [], [1, 2], None]),
}
# The pools whose keys may hold a top-level null.
NULL_POOLS = ("decimal", "decimal256", "list", "nullable_int", "struct", "timestamp_ns")


def _keyed_source(
    source_id: str,
    pool: str,
    n: int,
    data: dict[str, pa.DataType],
    seed: int,
    *,
    extra_tag: str | None = None,
) -> ArrowTableSource:
    """A source with tag ``k`` drawn from ``KEY_POOLS[pool]`` and the given data columns."""
    rng = random.Random(seed)
    arrow_type, values = KEY_POOLS[pool]
    columns: dict[str, pa.Array[Any]] = {
        "k": pa.array([rng.choice(values) for _ in range(n)], arrow_type)
    }
    tags = ["k"]
    if extra_tag is not None:
        columns[extra_tag] = pa.array(
            [rng.choice(["u", "v"]) for _ in range(n)], pa.large_string()
        )
        tags.append(extra_tag)
    for name, data_type in data.items():
        if pa.types.is_floating(data_type):
            column = pa.array([rng.random() for _ in range(n)], data_type)
        elif pa.types.is_integer(data_type):
            column = pa.array(list(range(n)), data_type)
        else:
            column = pa.array([f"{name}{i}" for i in range(n)], data_type)
        columns[name] = column
    schema = pa.schema(
        pa.field(name, column.type, nullable=column.null_count > 0)
        for name, column in columns.items()
    )
    return ArrowTableSource(
        pa.table(list(columns.values()), schema=schema),
        tag_columns=tags,
        tag_only_columns=True,
        source_id=source_id,
    )


# ---------------------------------------------------------------------------
# Join
# ---------------------------------------------------------------------------


def _join_kernel(inputs: Sequence[StreamProtocol]) -> StreamingJoinKernel:
    return StreamingJoin(Join(), inputs)


@pytest.mark.parametrize("shared", ["one key", "two keys"])
@pytest.mark.parametrize("pool", sorted(KEY_POOLS))
def test_join_two_inputs_every_key_type(pool: str, shared: str) -> None:
    left = _keyed_source(
        "a", pool, 12, {"x": pa.int64(), "x2": pa.float64()}, 1, extra_tag="g"
    )
    right = _keyed_source(
        "b",
        pool,
        10,
        {"y": pa.int64(), "y2": pa.large_string()},
        2,
        extra_tag="g" if shared == "two keys" else None,
    )
    for inputs in ((left, right), (right, left)):
        _check(_join_kernel, Join().static_process, inputs)


@pytest.mark.parametrize("pool", NULL_POOLS)
def test_join_three_inputs_with_null_keys(pool: str) -> None:
    sources = [
        _keyed_source(name, pool, 10, {f"x{name}": pa.int64()}, seed)
        for seed, name in enumerate("abc")
    ]
    for order in itertools.permutations(range(3)):
        _check(
            _join_kernel,
            Join().static_process,
            [sources[i] for i in order],
            seeds=range(3),
        )


@pytest.mark.parametrize(
    ("arrow_type", "values"),
    [
        (pa.large_list(pa.int64()), [None, [1]]),
        (pa.struct([("a", pa.int64())]), [None, {"a": 1}]),
        (pa.decimal256(40, 2), [None, Decimal("1.00")]),
    ],
)
@pytest.mark.parametrize(
    ("operator", "kernel"),
    [
        (Join(), StreamingJoin),
        (MergeJoin(), StreamingMergeJoin),
        (SemiJoin(), StreamingSemiJoin),
    ],
)
def test_a_null_key_matches_nothing(
    arrow_type: pa.DataType, values: list[Any], operator: Any, kernel: Any
) -> None:
    # The reviewer's minimal case: two null keys, one shared key, one-row batches.
    def keyed(source_id: str, data: str) -> ArrowTableSource:
        return ArrowTableSource(
            pa.table({"k": pa.array(values, arrow_type), data: [1, 2]}),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id=source_id,
        )

    inputs = (keyed("a", "v"), keyed("b", "w"))
    expected = _transport(operator.static_process(*map(_row_built, inputs)))
    assert expected.num_rows == 1
    _check(lambda i: kernel(operator, i), operator.static_process, inputs)


@pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
def test_join_three_inputs_every_argument_order(order: tuple[int, ...]) -> None:
    sources = [
        make_source(MAIN),
        make_source(P),
        make_source(Q),
    ]
    inputs = [sources[i] for i in order]
    _check(_join_kernel, Join().static_process, inputs, seeds=range(6))


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("roles", [PLAIN, DATA_TAGS, MIXED])
def test_join_four_inputs_in_each_tag_role(roles: str, variant: str) -> None:
    # Data-tags shared by several inputs keep their members' tokens pending through
    # the chain and fold them when the last step emits (``join_v1``).
    sources = [_arranged(spec, variant, roles) for spec in (MAIN, P, Q, R)]
    for inputs in (sources, list(reversed(sources))):
        _check(_join_kernel, Join().static_process, inputs, seeds=range(6))


def test_join_inputs_sharing_no_tag_give_every_pair() -> None:
    left = _keyed_source("a", "int", 5, {"x": pa.int64()}, 3)
    right = ArrowTableSource(
        pa.table({"h": ["p", "q", "r"], "y": [1.0, 2.0, 3.0]}),
        tag_columns=["h"],
        tag_only_columns=True,
        source_id="h",
    )
    _check(_join_kernel, Join().static_process, (left, right))


def test_join_inputs_of_one_pipeline_hash_sort_their_system_tags() -> None:
    # One schema, so one pipeline hash: the system-tag values are sorted per row. Two
    # inputs of one schema share their data columns, so only data-tags (merged by the
    # join, their tokens folded) can be joined.
    def keys_only(source_id: str, values: list[str]) -> ArrowTableSource:
        # ``k`` is a data-tag (no tag-only column): only data-tags can be joined here.
        return ArrowTableSource(
            pa.table({"k": pa.array(values, pa.large_string())}),
            tag_columns=["k"],
            tag_only_columns=(),
            source_id=source_id,
        )

    first = keys_only("a", ["a", "b", "a", "c", "b"])
    second = keys_only("b", ["b", "a", "b", "d"])
    assert first.pipeline_hash() == second.pipeline_hash()
    for inputs in ((first, second), (second, first)):
        _check(_join_kernel, Join().static_process, inputs)


def test_join_of_one_input_passes_its_rows() -> None:
    _check(_join_kernel, Join().static_process, (make_source(MAIN),))


# ---------------------------------------------------------------------------
# MergeJoin
# ---------------------------------------------------------------------------


def _merge_kernel(inputs: Sequence[StreamProtocol]) -> StreamingJoinKernel:
    return StreamingMergeJoin(MergeJoin(), inputs)


@pytest.mark.parametrize("shared", ["one key", "two keys"])
@pytest.mark.parametrize(
    "pool", ["int", "nullable_int", "float", "struct", "list", "decimal256"]
)
def test_merge_join_colliding_columns_in_both_argument_orders(
    pool: str, shared: str
) -> None:
    left = _keyed_source(
        "a", pool, 10, {"x": pa.int64(), "c": pa.float64()}, 6, extra_tag="g"
    )
    right = _keyed_source(
        "b",
        pool,
        8,
        {"c": pa.float64(), "y": pa.int64()},
        7,
        extra_tag="g" if shared == "two keys" else None,
    )
    for inputs in ((left, right), (right, left)):
        _check(_merge_kernel, MergeJoin().static_process, inputs)


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("roles", [PLAIN, DATA_TAGS, MIXED])
def test_merge_join_in_each_tag_role(roles: str, variant: str) -> None:
    main = _arranged(MAIN, variant, roles)
    partner = _arranged(P, variant, roles)
    for inputs in ((main, partner), (partner, main)):
        _check(_merge_kernel, MergeJoin().static_process, inputs)


# ---------------------------------------------------------------------------
# SemiJoin
# ---------------------------------------------------------------------------


def _semi_kernel(inputs: Sequence[StreamProtocol]) -> StreamingJoinKernel:
    return StreamingSemiJoin(SemiJoin(), inputs)


@pytest.mark.parametrize("shared", ["one key", "two keys"])
@pytest.mark.parametrize("pool", sorted(KEY_POOLS))
def test_semi_join_every_key_type(pool: str, shared: str) -> None:
    left = _keyed_source("a", pool, 12, {"x": pa.int64()}, 8, extra_tag="g")
    right = _keyed_source(
        "b",
        pool,
        5,
        {"y": pa.int64()},
        9,
        extra_tag="g" if shared == "two keys" else None,
    )
    _check(_semi_kernel, SemiJoin().static_process, (left, right))


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("roles", [PLAIN, DATA_TAGS, MIXED])
def test_semi_join_in_each_tag_role(roles: str, variant: str) -> None:
    main = _arranged(MAIN, variant, roles)
    for partner_spec in (P, Q):
        partner = make_source(partner_spec, rows=[0, 2])
        _check(_semi_kernel, SemiJoin().static_process, (main, partner))


def test_semi_join_without_a_shared_tag_passes_every_left_row() -> None:
    left = make_source(MAIN)
    right = ArrowTableSource(
        pa.table({"h": ["p"], "y": [1.0]}),
        tag_columns=["h"],
        tag_only_columns=True,
        source_id="h",
    )
    _check(_semi_kernel, SemiJoin().static_process, (left, right))


# ---------------------------------------------------------------------------
# Checks before the first batch (e1, ITL-856)
# ---------------------------------------------------------------------------


def _typed(source_id: str, key_type: pa.DataType, n: int) -> ArrowTableStream:
    table = pa.table(
        {"k": pa.array(list(range(n)), key_type), source_id: pa.array(list(range(n)))}
    )
    return ArrowTableStream(table, tag_columns=["k"])


@pytest.mark.parametrize(
    ("operator", "kernel"),
    [
        (Join(), StreamingJoin),
        (MergeJoin(), StreamingMergeJoin),
        (SemiJoin(), StreamingSemiJoin),
    ],
)
def test_disagreeing_key_types_raise_before_the_first_batch(
    operator: Any, kernel: Any
) -> None:
    # The sync path's error over rows ...
    with pytest.raises(InputValidationError) as sync_error:
        operator.static_process(_typed("x", pa.int16(), 2), _typed("y", pa.int32(), 2))
    # ... is the kernel's, from the descriptions, also when an input has no row.
    with pytest.raises(InputValidationError) as kernel_error:
        kernel(operator, (_typed("x", pa.int16(), 0), _typed("y", pa.int32(), 2)))
    assert str(kernel_error.value) == str(sync_error.value)


def test_a_batch_must_hold_its_inputs_columns_and_types() -> None:
    left, right = make_source(MAIN), make_source(P)
    kernel = StreamingJoin(Join(), (left, right))
    table = _transport(left)
    with pytest.raises(ValueError, match="lacks"):
        kernel.push(0, table.drop_columns(["d1"]).to_batches()[0])
    with pytest.raises(ValueError, match="'d1'"):
        kernel.push(
            0,
            table.set_column(
                table.column_names.index("d1"),
                "d1",
                table.column("d1").cast(pa.int32()),
            ).to_batches()[0],
        )


def test_a_rejected_batch_changes_nothing() -> None:
    # A batch refused for one column leaves the kernel as it was: the corrected batch
    # is taken, as on a fresh kernel.
    left = _with_null_column("x", True, "v", tag=False)
    right = _with_null_column("x", False, "w", tag=False)
    sent = _sent(left).combine_chunks()
    wrong = sent.set_column(
        sent.column_names.index("v"), "v", sent.column("v").cast(pa.int32())
    )
    for operator, kernel in ((MergeJoin(), StreamingMergeJoin),):
        instance = kernel(operator, (left, right))
        with pytest.raises(ValueError, match="'v'"):
            instance.push(0, wrong.to_batches()[0])
        out = instance.push(0, sent.to_batches()[0])
        out += instance.push(1, _sent(right).combine_chunks().to_batches()[0])
        out += instance.close(0) + instance.close(1)
        expected = _transport(
            operator.static_process(_row_built(left), _row_built(right))
        )
        assert_same_rows(out, instance, expected)


def test_an_input_closes_once_and_takes_no_batch_after() -> None:
    left, right = make_source(MAIN), make_source(P)
    kernel = StreamingJoin(Join(), (left, right))
    assert kernel.close(0) == []
    with pytest.raises(ValueError, match="closed already"):
        kernel.close(0)
    with pytest.raises(ValueError, match="closed already"):
        kernel.push(0, _transport(left).to_batches()[0])
    with pytest.raises(ValueError, match="no input 2"):
        kernel.push(2, _transport(left).to_batches()[0])


# ---------------------------------------------------------------------------
# What a kernel holds
# ---------------------------------------------------------------------------


def test_join_drops_a_sides_rows_when_the_other_side_closes() -> None:
    left, right = make_source(MAIN), make_source(P)
    kernel = StreamingJoin(Join(), (left, right))
    left_table, right_table = _transport(left), _transport(right)
    kernel.push(0, left_table.to_batches()[0])
    kernel.push(1, right_table.slice(0, 1).to_batches()[0])
    assert kernel.held_rows == left_table.num_rows + 1
    # The right input ends: no left row can match anything new, the right rows stay.
    kernel.close(1)
    assert kernel.held_rows == 1
    # A left row arriving now is matched against the right rows and not kept.
    kernel.push(0, left_table.slice(0, 2).to_batches()[0])
    assert kernel.held_rows == 1
    kernel.close(0)
    assert kernel.held_rows == 0


def test_semi_join_holds_undecided_left_rows_only_until_the_right_input_ends() -> None:
    left, right = make_source(MAIN), make_source(P, rows=[0])
    kernel = StreamingSemiJoin(SemiJoin(), (left, right))
    left_table = _transport(left)
    assert kernel.push(0, left_table.to_batches()[0]) == []
    assert kernel.held_rows == left_table.num_rows
    emitted = kernel.push(1, _transport(right).to_batches()[0])
    matched = sum(batch.num_rows for batch in emitted)
    assert matched > 0
    assert kernel.held_rows == left_table.num_rows - matched + 1
    # The right input ends: the undecided left rows are dropped; the right keys stay
    # for left rows still to arrive.
    kernel.close(1)
    assert kernel.held_rows == 1
    kernel.close(0)
    assert kernel.held_rows == 0


def test_kernels_change_no_sync_result() -> None:
    # A kernel applies the operator only to zero-row inputs; its sync result over rows
    # is the same before and after kernels were made from it.
    inputs = (make_source(MAIN), make_source(P))
    before = _rows(_transport(Join().static_process(*inputs)))
    operator = Join()
    StreamingJoin(operator, inputs)
    assert _rows(_transport(operator.static_process(*inputs))) == before


# ---------------------------------------------------------------------------
# Inputs rebuilt from rows: ``null`` columns are ``large_string`` (form F, ITL-1319)
# ---------------------------------------------------------------------------


def _with_null_column(
    name: str, null_type: bool, data: str, *, tag: bool, n: int = 2
) -> ArrowTableStream:
    """A raw stream with column ``name`` all null, typed ``null`` or ``large_string``."""
    column_type = pa.null() if null_type else pa.large_string()
    columns: dict[str, pa.Array[Any]] = {
        "k": pa.array(list(range(n)), pa.int64()),
        name: pa.array([None] * n, column_type),
        data: pa.array(list(range(n)), pa.int64()),
    }
    return ArrowTableStream(
        pa.table(list(columns.values()), names=list(columns)),
        tag_columns=["k", name] if tag else ["k"],
    )


ALL_KERNELS: list[tuple[Any, Any]] = [
    (Join(), StreamingJoin),
    (MergeJoin(), StreamingMergeJoin),
    (SemiJoin(), StreamingSemiJoin),
]


@pytest.mark.parametrize(("operator", "kernel"), ALL_KERNELS)
def test_a_null_typed_tag_meets_a_large_string_tag_as_rows_carry_it(
    operator: Any, kernel: Any
) -> None:
    # Rows carry the ``null`` tag as ``large_string``: the sync path over the inputs
    # rebuilt from rows accepts the pair (all null, so nothing matches), and so does
    # the kernel, built from the descriptions.
    left = _with_null_column("n", True, "v", tag=True)
    right = _with_null_column("n", False, "w", tag=True)
    for inputs in ((left, right), (right, left)):
        _check(lambda i: kernel(operator, i), operator.static_process, inputs)


def test_merge_join_merges_a_null_typed_and_a_large_string_column() -> None:
    left = _with_null_column("x", True, "v", tag=False)
    right = _with_null_column("x", False, "w", tag=False)
    for inputs in ((left, right), (right, left)):
        expected = _transport(MergeJoin().static_process(*map(_row_built, inputs)))
        assert expected.column("x").to_pylist() == [[None, None]] * 2
        _check(_merge_kernel, MergeJoin().static_process, inputs)


@pytest.mark.parametrize(("operator", "kernel"), ALL_KERNELS)
def test_a_zero_row_batch_of_the_zero_row_form_does_not_fix_a_type(
    operator: Any, kernel: Any
) -> None:
    # Both inputs describe ``x`` as ``null`` (a colliding data column for MergeJoin, a
    # shared tag otherwise). An empty batch typed as the zero-row form (``null``) holds
    # no value and is taken; the populated batches after it are in the row-built form
    # (``large_string``) and are taken too.
    tag = not isinstance(operator, MergeJoin)
    left = _with_null_column("x", True, "v", tag=tag)
    right = _with_null_column("x", True, "w", tag=tag)
    for inputs in ((left, right), (right, left)):
        instance = kernel(operator, inputs)
        out: list[pa.RecordBatch] = []
        for index, stream in enumerate(inputs):
            schema = _transport(stream).schema
            empty = pa.record_batch(
                [pa.array([], field.type) for field in schema], schema=schema
            )
            assert pa.types.is_null(empty.schema.field("x").type)
            out += instance.push(index, empty)
            out += instance.push(index, _sent(stream).combine_chunks().to_batches()[0])
        for index in range(2):
            out += instance.close(index)
        expected = _transport(operator.static_process(*map(_row_built, inputs)))
        assert_same_rows(out, instance, expected)


def test_a_null_typed_input_that_ends_empty_is_read_in_its_zero_row_form() -> None:
    # With no rows, the sync path reads an input in its zero-row form, where ``null``
    # stays ``null``: a ``null`` key against a ``large_string`` one is refused, while
    # the kernel, which cannot know the input will be empty, refuses at the last close.
    for operator, kernel in ALL_KERNELS:
        left = _with_null_column("n", True, "v", tag=True, n=0)
        right = _with_null_column("n", False, "w", tag=True)
        with pytest.raises(Exception) as sync_error:
            operator.static_process(_row_built(left), _row_built(right))
        instance = kernel(operator, (left, right))
        assert instance.push(1, _sent(right).combine_chunks().to_batches()[0]) == []
        assert instance.close(0) == []
        with pytest.raises(type(sync_error.value)) as kernel_error:
            instance.close(1)
        assert str(kernel_error.value) == str(sync_error.value)
        # Two ``null`` inputs that both end empty are accepted, as on the sync path.
        both = (left, _with_null_column("n", True, "w", tag=True, n=0))
        operator.static_process(*map(_row_built, both))
        instance = kernel(operator, both)
        assert instance.close(0) == []
        assert instance.close(1) == []


# ---------------------------------------------------------------------------
# System-tag flags are settled on the complete table
# ---------------------------------------------------------------------------


def test_merge_join_over_a_join_of_inputs_of_one_pipeline_hash() -> None:
    def tied(source_id: str, keys: list[int], groups: list[str]) -> ArrowTableSource:
        return ArrowTableSource(
            pa.table(
                {
                    "k": pa.array(keys, pa.int64()),
                    "g": pa.array(groups, pa.large_string()),
                }
            ),
            tag_columns=["k", "g"],
            # Both tags are data-tags (no tag-only column), stated, not the default.
            tag_only_columns=(),
            source_id=source_id,
        )

    tied_inputs = (
        tied("a", [1, 2, 3], ["x", "y", "x"]),
        tied("b", [2, 1, 3], ["y", "x", "x"]),
        tied("c", [3, 2, 1], ["x", "y", "x"]),
    )
    other = _keyed_source("o", "int", 6, {"z": pa.int64(), "w": pa.int8()}, 4)
    assert len({source.pipeline_hash() for source in tied_inputs}) == 1
    columns = {"system_tags": True}
    operator = Join()
    expected_values = None
    for inputs in itertools.permutations((*tied_inputs, other)):
        joined = operator(*inputs)
        computed = operator.static_process(*inputs)
        table = joined.as_table(columns=columns)
        prediction = joined.output_schema(columns=columns)
        assert prediction == computed.output_schema(columns=columns)
        tag_schema, _ = prediction
        names = [
            name for name in tag_schema if name.startswith(constants.SYSTEM_TAG_PREFIX)
        ]
        assert len(names) == 8
        fields = table.select(names).schema
        assert all(
            field.type == pa.large_string() and not field.nullable for field in fields
        )
        assert all(
            tag.as_table(columns=columns).select(names).schema == fields
            for tag, _ in joined.iter_data()
        )
        values = table.sort_by("k").select(names).to_pylist()
        if expected_values is None:
            expected_values = values
        assert values == expected_values

        kernel = StreamingJoin(operator, inputs)
        zero = kernel.zero_row_result.as_table(columns=columns)
        assert zero.num_rows == 0
        assert zero.select(names).schema == fields
        out = []
        for i, source in enumerate(inputs):
            for batch in _sent(source).to_batches():
                out.extend(kernel.push(i, batch))
        assert out
        tied_hash = tied_inputs[0].pipeline_hash().to_hex()
        tied_names = [name for name in names if f"::{tied_hash}:" in name]
        assert len(tied_names) == 6
        emitted = pa.Table.from_batches(out).sort_by("k").select(names)
        assert emitted.schema == fields
        assert emitted.to_pylist() == values

    joined = operator(*tied_inputs)
    for inputs in ((joined, other), (other, joined)):
        _check(_merge_kernel, MergeJoin().static_process, inputs)
        _check(_join_kernel, Join().static_process, inputs, seeds=range(4))


def test_join_keeps_nullable_tied_raw_system_tag_fields() -> None:
    schema = pa.schema(
        [
            pa.field("k", pa.int64(), False),
            pa.field(f"_tag_source_id::{'a' * 64}", pa.large_string(), False),
            pa.field(f"_tag_record_id::{'a' * 64}", pa.large_string(), True),
        ]
    )
    inputs = tuple(
        ArrowTableStream._from_derived_table(
            pa.Table.from_arrays(
                [
                    pa.array([1]),
                    pa.array([source], pa.large_string()),
                    pa.array([record], pa.large_string()),
                ],
                schema=schema,
            ),
            tag_columns=["k"],
            data_tags=["k"],
        )
        for source, record in (("a", "q"), ("b", "r"), ("c", "s"))
    )
    assert len({stream.pipeline_hash() for stream in inputs}) == 1
    columns = {"system_tags": True}
    for ordered in itertools.permutations(inputs):
        operator = Join()
        joined = operator(*ordered)
        expected = joined.as_table(columns=columns)
        record_fields = [
            f for f in expected.schema if f.name.startswith("_tag_record_id")
        ]
        assert len(record_fields) == 3
        assert all(f.nullable for f in record_fields)
        pq.write_table(expected, pa.BufferOutputStream())
        assert joined.output_schema(columns=columns) == operator.static_process(
            *ordered
        ).output_schema(columns=columns)
        kernel = StreamingJoin(operator, ordered)
        names = expected.column_names
        assert (
            kernel.zero_row_result.as_table(columns=columns).select(names).schema
            == expected.schema
        )
        emitted = [
            result
            for i, stream in enumerate(ordered)
            for batch in _transport(stream).to_batches()
            for result in kernel.push(i, batch)
        ]
        assert pa.Table.from_batches(emitted).select(names).equals(expected)


# ---------------------------------------------------------------------------
# A refusal that depends on values is raised when its batch arrives
# ---------------------------------------------------------------------------


def _data_tag_stream(data: str, tokens: list[list[str]]) -> ArrowTableStream:
    """A stream with data-tag ``k`` whose source info is a token list per row.

    ``k`` and the data column are lists: a list token needs list data (the
    token-shape rule, ITL-1491). The rule reads types only, so a token list may
    still be longer than its data list, which is what these tests are about.
    """
    token_list = pa.large_list(pa.large_string())
    values = pa.large_list(pa.int64())
    return ArrowTableStream._from_derived_table(
        pa.table(
            {
                "k": pa.array([[1], [2]], values),
                data: pa.array([[1], [2]], values),
                "_source_k": pa.array(tokens, token_list),
                f"_source_{data}": pa.array([["s"], ["t"]], token_list),
            }
        ),
        tag_columns=["k"],
        data_tags=["k"],
    )


@pytest.mark.parametrize(
    ("operator", "kernel"), [(Join(), StreamingJoin), (MergeJoin(), StreamingMergeJoin)]
)
def test_source_info_lists_of_different_lengths_raise_when_their_batch_arrives(
    operator: Any, kernel: Any
) -> None:
    # The descriptions agree (one type of token list); the lengths are values. The
    # sync path refuses the run; the kernel raises the same error when the offending
    # pair arrives, after the rows already decided (module docstring).
    left = _data_tag_stream("v", [["a"], ["b"]])
    right = _data_tag_stream("w", [["c"], ["d", "e"]])
    with pytest.raises(ValueError, match="different lengths") as sync_error:
        operator.static_process(_row_built(left), _row_built(right))
    instance = kernel(operator, (left, right))
    instance.push(0, _sent(left).combine_chunks().to_batches()[0])
    sent = _sent(right).combine_chunks()
    emitted = instance.push(1, sent.slice(0, 1).to_batches()[0])
    assert sum(batch.num_rows for batch in emitted) == 1
    with pytest.raises(ValueError, match="different lengths") as kernel_error:
        instance.push(1, sent.slice(1, 1).to_batches()[0])
    assert str(kernel_error.value) == str(sync_error.value)


def test_join_releases_every_step_once_an_input_ends_empty() -> None:
    # Three inputs: when the first in canonical order ends with no row, no step can
    # emit again, so the rows of the other inputs are not held while they are open.
    sources = [make_source(MAIN), make_source(P), make_source(Q)]
    order = sorted(range(3), key=lambda i: sources[i].pipeline_hash().to_hex())
    for first in (order[0], order[1]):
        kernel = StreamingJoin(Join(), sources)
        assert kernel.close(first) == []
        for index in range(3):
            if index != first:
                kernel.push(
                    index, _sent(sources[index]).combine_chunks().to_batches()[0]
                )
        assert kernel.held_rows == 0
        rest = [index for index in range(3) if index != first]
        assert kernel.close(rest[0]) == []
        assert kernel.close(rest[1]) == []


def test_join_releases_the_steps_before_one_that_cannot_emit() -> None:
    # The last input in canonical order ends empty: the earlier steps' rows could
    # only reach that step, so none is held.
    sources = [make_source(MAIN), make_source(P), make_source(Q)]
    order = sorted(range(3), key=lambda i: sources[i].pipeline_hash().to_hex())
    # The last input ends first: later arrivals of the others are not kept.
    kernel = StreamingJoin(Join(), sources)
    assert kernel.close(order[2]) == []
    for index in order[:2]:
        kernel.push(index, _sent(sources[index]).combine_chunks().to_batches()[0])
    assert kernel.held_rows == 0
    # The others' rows arrive first and are held; the last input then ends with no
    # row, and every held row is released (CodeRabbit on PR 510).
    kernel = StreamingJoin(Join(), sources)
    for index in order[:2]:
        kernel.push(index, _sent(sources[index]).combine_chunks().to_batches()[0])
    assert kernel.held_rows > 0
    assert kernel.close(order[2]) == []
    assert kernel.held_rows == 0


@pytest.mark.parametrize("pool", NULL_POOLS)
def test_semi_join_never_holds_a_left_row_with_a_null_key(pool: str) -> None:
    left = _keyed_source("a", pool, 30, {"x": pa.int64()}, 11)
    # The same seed: a right row for every left key, the null ones included.
    right = _keyed_source("b", pool, 30, {"y": pa.int64()}, 11)
    left_rows = _sent(left).combine_chunks()
    null_keys = left_rows.column("k").null_count
    assert null_keys > 0
    kernel = StreamingSemiJoin(SemiJoin(), (left, right))
    assert kernel.push(0, left_rows.to_batches()[0]) == []
    assert kernel.held_rows == left_rows.num_rows - null_keys
    # The left input ends and the right rows arrive: every left row with a key is
    # emitted, and nothing is held.
    kernel.close(0)
    emitted = kernel.push(1, _sent(right).combine_chunks().to_batches()[0])
    assert sum(batch.num_rows for batch in emitted) == left_rows.num_rows - null_keys
    assert kernel.held_rows == 0
    assert kernel.close(1) == []


def test_join_still_refuses_merged_source_info_when_a_later_input_ends_empty() -> None:
    # The sync path joins the inputs in canonical order: it merges the first two
    # inputs' data-tag source info (refusing lists of different lengths) before it
    # meets the empty last input. The kernel's earlier steps keep matching after that
    # input closed, so it refuses the same pair with the same error.
    def stream(data: str, tokens: list[list[str]]) -> ArrowTableStream:
        return (
            _data_tag_stream(data, tokens) if tokens else _empty_data_tag_stream(data)
        )

    variants = {
        name: [
            stream("v", [] if name == "v" else [["a"], ["b"]]),
            stream("w", [] if name == "w" else [["c"], ["d", "e"]]),
            stream("z", [] if name == "z" else [["f"], ["g", "h", "i"]]),
        ]
        for name in ("v", "w", "z")
    }
    checked = 0
    for name, inputs in variants.items():
        order = sorted(range(3), key=lambda i: inputs[i].pipeline_hash().to_hex())
        empty = "vwz".index(name)
        if order[2] != empty:
            continue
        first, second = order[0], order[1]
        rebuilt = [_row_built(s) for s in inputs]
        with pytest.raises(ValueError, match="different lengths") as sync_error:
            Join().static_process(*rebuilt)
        kernel = StreamingJoin(Join(), inputs)
        assert kernel.close(empty) == []
        kernel.push(first, _sent(inputs[first]).combine_chunks().to_batches()[0])
        with pytest.raises(ValueError, match="different lengths") as kernel_error:
            kernel.push(second, _sent(inputs[second]).combine_chunks().to_batches()[0])
        assert str(kernel_error.value) == str(sync_error.value)
        checked += 1
    assert checked > 0


def _empty_data_tag_stream(data: str) -> ArrowTableStream:
    """``_data_tag_stream``'s columns, with no row."""
    return ArrowTableStream._from_derived_table(
        _data_tag_stream(data, [["x"], ["y"]])
        .as_table(columns=TRANSPORT_COLUMNS)
        .slice(0, 0),
        tag_columns=["k"],
        data_tags=["k"],
    )


@pytest.mark.parametrize(("operator", "kernel"), ALL_KERNELS)
def test_an_empty_run_ends_with_the_types_of_the_sync_result(
    operator: Any, kernel: Any
) -> None:
    # The left input ends with no row and a ``null`` data column: the sync result has
    # no row and keeps ``x: null``. The kernel emits nothing and its zero-row result,
    # the output's description, takes the sync result's types at the last close.
    left = _with_null_column("x", True, "v", tag=False, n=0)
    right = ArrowTableStream(
        pa.table({"k": pa.array([0, 1], pa.int64()), "y": pa.array([1, 2])}),
        tag_columns=["k"],
    )
    want = _transport(operator.static_process(_row_built(left), _row_built(right)))
    assert want.num_rows == 0
    assert pa.types.is_null(want.schema.field("x").type)
    instance = kernel(operator, (left, right))
    out = instance.push(1, _sent(right).combine_chunks().to_batches()[0])
    out += instance.close(1) + instance.close(0)
    assert out == []
    assert_same_rows(out, instance, want)


@pytest.mark.parametrize("row_count", [0, 2])
@pytest.mark.parametrize("column", ["k", "x", "unused", "__unused"])
@pytest.mark.parametrize(
    "bad_type",
    [
        pa.null(),
        pa.large_list(pa.null()),
        pa.struct([("child", pa.null())]),
    ],
)
def test_a_source_refuses_a_null_typed_column(
    row_count: int, column: str, bad_type: pa.DataType
) -> None:
    arrays: dict[str, pa.Array[Any]] = {
        "k": pa.array([1] * row_count, pa.int64()),
        "g": pa.array(["group"] * row_count, pa.large_string()),
        "x": pa.array([2] * row_count, pa.int64()),
        "y": pa.array([3] * row_count, pa.int64()),
    }
    fields: dict[str, pa.Field[Any]] = {
        name: pa.field(name, values.type, nullable=False)
        for name, values in arrays.items()
    }
    arrays[column] = pa.array([None] * row_count, type=bad_type)
    fields[column] = pa.field(column, bad_type)
    for order in (list(fields), list(reversed(fields))):
        table = pa.Table.from_arrays(
            [arrays[name] for name in order],
            schema=pa.schema([fields[name] for name in order]),
        )
        message = (
            rf"{column!r}.*drop them first"
            if column == "__unused"
            else rf"{column!r}.*declare a supported nullable type"
        )
        with pytest.raises(InputValidationError, match=message):
            ArrowTableSource(
                table, tag_columns=["k", "g"], tag_only_columns=True, source_id="s"
            )


def _tokens_stream(
    data: str, keys: list[int], tokens: list[list[str]]
) -> ArrowTableStream:
    """A stream with data-tag ``k`` (keys in this order) and token lists per row.

    ``k`` and the data column are lists, as their list tokens need (the token-shape
    rule, ITL-1491).
    """
    token_list = pa.large_list(pa.large_string())
    values = pa.large_list(pa.int64())
    return ArrowTableStream._from_derived_table(
        pa.table(
            {
                "k": pa.array([[key] for key in keys], values),
                data: pa.array([[i] for i in range(len(keys))], values),
                "_source_k": pa.array(tokens, token_list),
                f"_source_{data}": pa.array([["s"]] * len(keys), token_list),
            }
        ),
        tag_columns=["k"],
        data_tags=["k"],
    )


@pytest.mark.parametrize(
    ("operator", "kernel"), [(Join(), StreamingJoin), (MergeJoin(), StreamingMergeJoin)]
)
def test_with_several_offending_pairs_the_first_observed_is_refused(
    operator: Any, kernel: Any
) -> None:
    # Both pairs (k=1, k=2) have token lists of different lengths. Which one is
    # reported depends on arrival; the type is the sync path's and the message has its
    # form (module docstring).
    left = _tokens_stream("v", [1, 2], [["a"], ["b"]])
    right = _tokens_stream("w", [2, 1], [["c", "d"], ["e", "f", "g"]])
    form = r"cannot merge source info of lists of different lengths: \[(\d+), (\d+)\]"
    with pytest.raises(ValueError, match=form):
        operator.static_process(_row_built(left), _row_built(right))
    inputs = (left, right)
    for whole in (0, 1):
        instance = kernel(operator, inputs)
        instance.push(whole, _sent(inputs[whole]).combine_chunks().to_batches()[0])
        first_row = _sent(inputs[1 - whole]).combine_chunks().slice(0, 1)
        with pytest.raises(ValueError, match=form) as error:
            instance.push(1 - whole, first_row.to_batches()[0])
        # Each schedule exposes one pair: the left input whole, then the right's first
        # row (k=2: lengths 1 and 2); the right whole, then the left's first row (k=1:
        # lengths 1 and 3). The order of the two lengths follows the merge's sides.
        lengths = re.search(form, str(error.value))
        assert lengths is not None
        assert sorted(map(int, lengths.groups())) == ([1, 2] if whole == 0 else [1, 3])


def test_join_releases_every_step_once_an_input_ends_with_only_null_keys() -> None:
    # A closed input whose rows all have a null key can match nothing: as good as
    # empty, so no step holds rows for it.
    def keyed(source_id: str, keys: list[int | None], data: str) -> ArrowTableSource:
        column = pa.array(keys, pa.int64())
        return ArrowTableSource(
            pa.table(
                [column, pa.array(list(range(len(keys))), pa.int64())],
                schema=pa.schema(
                    [
                        pa.field("k", pa.int64(), nullable=True),
                        pa.field(data, pa.int64()),
                    ]
                ),
            ),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id=source_id,
        )

    for null_input in range(3):
        sources = [
            keyed(
                name,
                [None, None] if i == null_input else [1, 2, 3, 1, 2, 3],
                f"d{name}",
            )
            for i, name in enumerate("abc")
        ]
        kernel = StreamingJoin(Join(), sources)
        # A null key matches nothing: no push emits a row.
        assert (
            kernel.push(
                null_input, _sent(sources[null_input]).combine_chunks().to_batches()[0]
            )
            == []
        )
        assert kernel.close(null_input) == []
        for index in range(3):
            if index != null_input:
                assert (
                    kernel.push(
                        index, _sent(sources[index]).combine_chunks().to_batches()[0]
                    )
                    == []
                ), (null_input, index)
        assert kernel.held_rows == 0, null_input


def test_the_oracle_tells_nested_temporal_values_apart() -> None:
    # Python values drop nanoseconds; the oracle compares temporal values, at any
    # depth, as their integers.
    for arrow_type, wrap in (
        (pa.large_list(pa.time64("ns")), lambda v: [v]),
        (pa.struct([("t", pa.timestamp("ns", tz="UTC"))]), lambda v: {"t": v}),
    ):
        one = pa.table({"x": pa.array([wrap(1)], arrow_type)})
        two = pa.table({"x": pa.array([wrap(2)], arrow_type)})
        assert _rows(one) != _rows(two)
        assert _rows(one) == _rows(pa.table({"x": pa.array([wrap(1)], arrow_type)}))


# ---------------------------------------------------------------------------
# CodeRabbit on PR 510
# ---------------------------------------------------------------------------


def _with_meta(spec: Spec, arrangement: Arrangement) -> ArrowTableStream:
    """``spec`` in ``arrangement`` as a raw stream over its source's table, with a
    meta (``__``) column, which a raw stream lists as data."""
    from orcapod.core.data_tags import stream_data_tags

    source = make_source(spec, arrangement)
    table = source.as_table(columns={"system_tags": True, "source": True})
    table = table.append_column(
        "__note", pa.array([f"n{i}" for i in range(table.num_rows)], pa.large_string())
    )
    return ArrowTableStream._from_derived_table(
        table,
        tag_columns=list(arrangement.tag_order),
        data_tags=stream_data_tags(source),
    )


def _meta_arrangements() -> list[Any]:
    from .several_items import arrangements

    params = []
    for arrangement in arrangements(P):
        declared = arrangement.tag_order == P.tags
        q_order = Q.tags if declared else tuple(reversed(Q.tags))
        paired = Arrangement(q_order, arrangement.layout, arrangement.roles)
        label = f"{'-'.join(arrangement.tag_order)}:{arrangement.layout}:{arrangement.roles}"
        params.append(pytest.param(arrangement, paired, id=label))
    return params


@pytest.mark.parametrize(("left", "right"), _meta_arrangements())
def test_merge_join_over_inputs_with_a_meta_column(
    left: Arrangement, right: Arrangement
) -> None:
    """CodeRabbit on PR 510: a raw stream lists its meta columns as data, and both
    inputs carry ``__note``; no operator carries a meta column, so it is not a
    colliding data column (the kernel raised ``KeyError``). Every tag order, layout
    and role."""
    inputs = (_with_meta(P, left), _with_meta(Q, right))
    _check(_merge_kernel, MergeJoin(), inputs, seeds=range(3))


def _token_stream(tokens: list[Any], token_type: pa.DataType) -> ArrowTableStream:
    """Tag ``k``, data ``x``, and ``x``'s source info as the given tokens.

    ``x`` has the tokens' list layers (the token-shape rule, ITL-1491).
    """
    from tests.token_shapes import data_for, data_type_for

    data_type = data_type_for(token_type)
    return ArrowTableStream._from_derived_table(
        pa.table(
            {
                "k": pa.array([1, 2], pa.int64()),
                "x": pa.array(
                    [data_for(t, v, data_type) for t, v in zip(tokens, (10, 20))],
                    data_type,
                ),
                "_source_x": pa.array(tokens, token_type),
            }
        ),
        tag_columns=["k"],
    )


DEEP = pa.large_list(pa.large_list(pa.large_string()))
SHALLOW = pa.large_list(pa.large_string())


@pytest.mark.parametrize(
    ("tokens", "token_type"),
    [
        ([None, None], pa.large_string()),
        ([[], []], SHALLOW),
        ([[None], []], SHALLOW),
        (["s::r0::x", "s::r1::x"], pa.large_string()),
    ],
    ids=["all_null", "empty_lists", "null_item_and_empty", "strings"],
)
@pytest.mark.parametrize(
    "make_kernel",
    [_join_kernel, _merge_kernel, _semi_kernel],
    ids=["join", "merge_join", "semi_join"],
)
def test_a_batch_that_declares_another_token_type_than_its_stream_is_refused(
    tokens: list[Any],
    token_type: pa.DataType,
    make_kernel: Callable[[Sequence[StreamProtocol]], StreamingJoinKernel],
) -> None:
    """CodeRabbit on PR 510, restated for ITL-1491: a source-info column's type is
    the one its stream declares, and a batch never brings its own. A batch whose
    tokens are carried in another type (fewer list levels, as a row once typed
    nulls and empty lists from their values; or plain strings) is refused, naming
    the column and both types, and changes nothing. It used to be converted to the
    stream's type when every value allowed it."""
    left = _token_stream([[["a"]], [["b"]]], DEEP)
    right = ArrowTableStream(
        pa.table(
            {"k": pa.array([1, 2], pa.int64()), "y": pa.array([5, 6], pa.int64())}
        ),
        tag_columns=["k"],
    )
    kernel = make_kernel((left, right))
    sent = _sent(left).combine_chunks()
    index = sent.schema.get_field_index("_source_x")
    batch = sent.set_column(
        index, pa.field("_source_x", token_type), pa.array(tokens, token_type)
    ).to_batches()[0]
    assert batch.schema.field("_source_x").type != DEEP
    with pytest.raises(ValueError, match="_source_x") as refused:
        _ = kernel.push(0, batch)
    assert str(token_type) in str(refused.value) and str(DEEP) in str(refused.value)
    # The refused batch changed nothing: the stream's own batch is taken after it.
    out = kernel.push(0, sent.to_batches()[0])
    out += kernel.push(1, _sent(right).combine_chunks().to_batches()[0])
    out += kernel.close(0) + kernel.close(1)
    assert sum(batch.num_rows for batch in out) == 2


@pytest.mark.parametrize("mismatch", ["item_name", "item_metadata"])
@pytest.mark.parametrize(
    "make_kernel",
    [_join_kernel, _merge_kernel, _semi_kernel],
    ids=["join", "merge_join", "semi_join"],
)
def test_a_first_batch_with_different_token_item_fields_is_refused(
    mismatch: str,
    make_kernel: Callable[[Sequence[StreamProtocol]], StreamingJoinKernel],
) -> None:
    """The first batch must match the stream's nested item name and metadata."""
    values = [["a"], ["b"]]
    string = pa.large_string()
    declared = pa.large_list(pa.field("member", string, metadata={"m": "original"}))
    wrong = (
        pa.large_list(pa.field("other", string, metadata={"m": "original"}))
        if mismatch == "item_name"
        else pa.large_list(pa.field("member", string, metadata={"m": "changed"}))
    )
    left = _token_stream(values, declared)
    right = ArrowTableStream(pa.table({"k": [1, 2], "y": [5, 6]}), tag_columns=["k"])
    kernel = make_kernel((left, right))
    sent = _sent(left).combine_chunks()
    index = sent.schema.get_field_index("_source_x")
    field = sent.schema.field(index)
    assert field.type.equals(declared, check_metadata=True)
    assert not field.type.equals(wrong, check_metadata=True)
    batch = sent.set_column(
        index, field.with_type(wrong), pa.array(values, type=wrong)
    ).to_batches()[0]
    with pytest.raises(ValueError, match="_source_x"):
        _ = kernel.push(0, batch)

    out = kernel.push(0, sent.to_batches()[0])
    out += kernel.push(1, _sent(right).combine_chunks().to_batches()[0])
    out += kernel.close(0) + kernel.close(1)
    assert sum(batch.num_rows for batch in out) == 2
    assert all(
        batch.schema.field("_source_x").type.equals(declared, check_metadata=True)
        for batch in out
        if batch.num_rows
    )


@pytest.mark.parametrize(
    "tokens",
    [[[], []], [[[None]], [[]]], [[[None]], [["b"]]]],
    ids=["empty_lists", "null_and_empty_inner_lists", "null_token_inside"],
)
@pytest.mark.parametrize(
    "make_kernel",
    [_join_kernel, _merge_kernel, _semi_kernel],
    ids=["join", "merge_join", "semi_join"],
)
def test_tokens_that_show_fewer_levels_keep_their_streams_type(
    tokens: list[Any],
    make_kernel: Callable[[Sequence[StreamProtocol]], StreamingJoinKernel],
) -> None:
    """Empty lists and nulls inside a token show fewer list levels than the column
    has; carried in the stream's declared type they are taken, every token kept."""
    from orcapod.core.operators.static_output_pod import concatenate_batches

    left = _token_stream(tokens, DEEP)
    right = ArrowTableStream(
        pa.table(
            {"k": pa.array([1, 2], pa.int64()), "y": pa.array([5, 6], pa.int64())}
        ),
        tag_columns=["k"],
    )
    kernel = make_kernel((left, right))
    out = kernel.push(0, _sent(left).combine_chunks().to_batches()[0])
    out += kernel.push(1, _sent(right).combine_chunks().to_batches()[0])
    out += kernel.close(0) + kernel.close(1)
    got = concatenate_batches(out)
    assert got is not None and got.num_rows == 2
    assert got.schema.field("_source_x").type == DEEP
    by_key = dict(zip(got.column("k").to_pylist(), got.column("_source_x").to_pylist()))
    assert by_key == {1: tokens[0], 2: tokens[1]}


@pytest.mark.parametrize(
    "make_kernel",
    [_join_kernel, _merge_kernel, _semi_kernel],
    ids=["join", "merge_join", "semi_join"],
)
def test_empty_batch_token_type_must_match_stream(
    make_kernel: Callable[[Sequence[StreamProtocol]], StreamingJoinKernel],
) -> None:
    """A wrong token type is refused even without any rows in the batch."""
    left = _token_stream([[["a"]], [["b"]]], DEEP)
    right = ArrowTableStream(pa.table({"k": [1, 2], "y": [5, 6]}), tag_columns=["k"])
    good = _sent(left).combine_chunks().to_batches()[0]
    index = good.schema.get_field_index("_source_x")
    empty_columns = list(good.slice(0, 0).columns)
    empty_columns[index] = pa.nulls(0)
    wrong = pa.RecordBatch.from_arrays(
        empty_columns,
        schema=good.schema.set(index, good.schema.field(index).with_type(pa.null())),
    )
    kernel = make_kernel((left, right))
    with pytest.raises(ValueError, match=r"'_source_x'.*null.*large_list"):
        kernel.push(0, wrong)
    assert kernel.push(0, good.slice(0, 0)) == []
    out = kernel.push(0, good) + kernel.push(
        1, _sent(right).combine_chunks().to_batches()[0]
    )
    out += kernel.close(0) + kernel.close(1)
    assert sum(batch.num_rows for batch in out) == 2


@pytest.mark.parametrize("matched", [[1], [1, 2], [3]], ids=["subset", "all", "none"])
def test_merge_join_preserves_system_tag_declarations(matched: list[int]) -> None:
    """Prediction, Arrow tables, async rows and batches share the input fields."""
    import asyncio

    from orcapod.channels import Channel

    fields = [
        pa.field("_tag_nullable", pa.large_string(), metadata={b"owner": b"raw"}),
        pa.field("_tag_required", pa.large_string(), nullable=False),
    ]
    left = ArrowTableStream._from_derived_table(
        pa.Table.from_arrays(
            [
                pa.array([1, 2]),
                pa.array([3, 4]),
                pa.array(["one", "two"], fields[0].type),
                pa.array(["a", "b"], fields[1].type),
            ],
            schema=pa.schema(
                [pa.field("k", pa.int64()), pa.field("x", pa.int64()), *fields]
            ),
        ),
        tag_columns=["k"],
    )
    right = ArrowTableStream(
        pa.table({"k": matched, "y": [5] * len(matched)}), tag_columns=["k"]
    )
    operator = MergeJoin()
    node = operator(left, right)
    result = operator.static_process(left, right)
    kernel = StreamingMergeJoin(operator, (left, right))
    config = {"system_tags": True}

    def system_tag_fields(schema: pa.Schema) -> "list[pa.Field[Any]]":
        return [field for field in schema if field.name.startswith("_tag_")]

    expected = system_tag_fields(node.arrow_schema())
    assert pa.schema(
        [field.with_name(field.name.split("::")[0]) for field in expected]
    ).equals(pa.schema(fields), check_metadata=True)
    assert pa.schema(system_tag_fields(result.as_table(columns=config).schema)).equals(
        pa.schema(expected), check_metadata=True
    )
    assert pa.schema(
        system_tag_fields(kernel.zero_row_result.as_table(columns=config).schema)
    ).equals(pa.schema(expected), check_metadata=True)
    emitted = [
        out
        for i, stream in enumerate((left, right))
        for batch in _sent(stream).to_batches()
        for out in kernel.push(i, batch)
    ]
    assert sum(batch.num_rows for batch in emitted) == result.as_table().num_rows
    assert all(
        pa.schema(system_tag_fields(batch.schema)).equals(
            pa.schema(expected), check_metadata=True
        )
        for batch in emitted
    )

    async def async_fields() -> list[pa.Schema]:
        incoming = [Channel(buffer_size=4), Channel(buffer_size=4)]
        out = Channel(buffer_size=4)
        for stream, channel in zip((left, right), incoming, strict=True):
            for row in stream.iter_data():
                await channel.writer.send(row)
            await channel.writer.close()
        await operator.async_execute(
            [channel.reader for channel in incoming],
            out.writer,
            input_pipeline_hashes=(left.pipeline_hash(), right.pipeline_hash()),
        )
        return [
            tag.as_table(columns=config).schema for tag, _ in await out.reader.collect()
        ]

    actual = asyncio.run(async_fields())
    assert len(actual) == result.as_table().num_rows
    assert all(
        pa.schema(system_tag_fields(schema)).equals(
            pa.schema(expected), check_metadata=True
        )
        for schema in actual
    )


@pytest.mark.parametrize("kind", ["semijoin", "rejoin"])
@pytest.mark.parametrize("nullable", [False, True], ids=["required", "nullable"])
def test_filtering_join_kernels_preserve_system_tag_fields(
    kind: str, nullable: bool
) -> None:
    """Each emitted field and zero-row declaration agrees with sync."""
    from orcapod.core.operators import Rejoin
    from orcapod.core.operators.streaming_joins import StreamingRejoin

    name = "_tag_custom"
    field = pa.field(
        name, pa.large_string(), nullable=nullable, metadata={b"owner": b"raw"}
    )
    values = pa.array(["selected", "another"], field.type)
    left = ArrowTableStream._from_derived_table(
        pa.Table.from_arrays(
            [pa.array([1, 2]), pa.array([10, 20]), values],
            schema=pa.schema(
                [pa.field("k", pa.int64()), pa.field("x", pa.int64()), field]
            ),
        ),
        tag_columns=["k"],
    )
    right_table = pa.table({"k": [1, 2], "y": [30, 40]})
    if kind == "rejoin":
        right = ArrowTableStream._from_derived_table(
            right_table.append_column(field, values), tag_columns=["k"]
        )
        operator = Rejoin()
        kernel = StreamingRejoin(operator, (left, right))
    else:
        right = ArrowTableStream(right_table, tag_columns=["k"])
        operator = SemiJoin()
        kernel = StreamingSemiJoin(operator, (left, right))
    expected = operator.static_process(left, right).as_table(columns=TRANSPORT_COLUMNS)
    assert expected.schema.field(name).equals(field, check_metadata=True)
    assert (
        kernel.zero_row_result.as_table(columns=TRANSPORT_COLUMNS)
        .schema.field(name)
        .equals(field, check_metadata=True)
    )
    out = [
        result
        for i, stream in enumerate((left, right))
        for result in kernel.push(i, _sent(stream).combine_chunks().to_batches()[0])
    ]
    out += kernel.close(0) + kernel.close(1)
    assert out
    assert all(
        batch.schema.field(name).equals(field, check_metadata=True) for batch in out
    )
    assert_same_rows(out, kernel, expected)
