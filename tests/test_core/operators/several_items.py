"""Streams with several tag and several data columns, in several arrangements (ITL-1236).

An argument that takes several items (column names, a mapping, input streams) must be
tested with two or more items, in more than one order, in each role a column can have
(plain tag, data, data-tag), on inputs with two or more tags AND two or more data columns,
on the sync and the async path. A stream with one tag and one data column cannot show a
result that depends on column order or role: ``GroupBy``'s did (ITL-1226).

This module is the shared family of such inputs. ``main_source`` has three tags
(``t1``, ``t2``, ``t3``) and three data columns (``d1``, ``d2``, ``d3``); the join
partners ``P``, ``Q`` and ``R`` share some of those tags and add data columns of their
own. Each source can be built in any ``Arrangement``:

* the order of its tag columns (``tag_order``);
* the physical order of its table's columns (``layout``: tags first, data first and
  reversed, or interleaved);
* the role of its tags (``roles``): all plain (``tag_only_columns=True``), all data-tags
  (the default of a source), or mixed (one plain tag, the others data-tags).

``fingerprint`` is what must not depend on an arrangement or on the order of an argument
that names a set: the rows (values, system tags, row hashes, source info), the stream's
content and pipeline hashes, and the column names of each group. ``presentation`` is the
column order, which follows the input as for every operator and enters no hash.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, TypeAlias

import pyarrow as pa

from orcapod.channels import Channel
from orcapod.core.operators import SemiJoin
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams.base import StreamBase
from orcapod.protocols.core_protocols import (
    DataProtocol,
    StreamProtocol,
    TagProtocol,
)
from orcapod.system_constants import constants

Row: TypeAlias = tuple[TagProtocol, DataProtocol]

CUSTOM_ID_TAG_CASES = (
    (("source_id",), False),
    (("record_id",), True),
    (("source_id::alias", "record_id::alias"), False),
    (("tag_source_id",), False),
)


TIED_JOIN_PROJECTIONS: dict[str, Callable[[StreamBase], StreamBase]] = {
    "reviewer_select_data": lambda source: source.select_data_columns(["k", "l"]),
    "select_data_columns": lambda source: source.select_data_columns(["k", "l"]),
    "select_tag_columns": lambda source: source.select_tag_columns(["k", "l"]),
    "select_columns": lambda source: source.select_columns(["k", "l"]),
    "drop_data_columns": lambda source: source.drop_data_columns(["d1", "d2"]),
    "drop_tag_columns": lambda source: source.drop_tag_columns(["t1", "t2"]),
    "drop_columns": lambda source: source.drop_columns(["t1", "t2", "d1", "d2"]),
    "map_tags": lambda source: source.map_tags({"t1": "x1", "t2": "x2"}),
    "map_data": lambda source: source.map_data({"d1": "e1", "d2": "e2"}).tag_by(
        "e1", "e2"
    ),
    "map_columns": lambda source: source.map_columns({"t1": "x1", "t2": "x2"}).tag_by(
        "d1", "d2"
    ),
}


def tied_join_custom_id_sources(
    custom_names: tuple[str, ...],
    *,
    same_source: bool,
    projection: str | None = None,
    project_both: bool = True,
) -> tuple[list[StreamProtocol], list[dict[str, str | int]]]:
    """Build operands whose custom values conflict with provenance ID order.

    Expected rows include just the join keys and system tags. A projection on
    one input gives it a distinct pipeline hash, hence a fixed position.
    """
    tags = ["k", "l"]
    plain_tags = (
        ["t1", "t2"]
        if projection
        in (
            "select_tag_columns",
            "drop_tag_columns",
            "drop_columns",
            "map_tags",
            "map_columns",
        )
        else []
    )
    data = (
        ["d1", "d2"]
        if projection
        in (
            "select_data_columns",
            "drop_data_columns",
            "select_columns",
            "drop_columns",
            "map_data",
            "map_columns",
        )
        else []
    )
    extra = plain_tags + data
    schema = pa.schema(
        [
            *(pa.field(name, pa.int64(), nullable=False) for name in [*tags, *extra]),
            *(
                pa.field(name, pa.large_string(), nullable=False)
                for name in custom_names
            ),
        ]
    )
    sources = [
        ArrowTableSource(
            pa.Table.from_pylist(
                [
                    {
                        "k": key,
                        "l": key + 2,
                        **dict.fromkeys(extra, key),
                        **dict.fromkeys(custom_names, value),
                    }
                    for key in keys
                ],
                schema,
            ),
            tag_columns=[*tags, *plain_tags],
            tag_only_columns=True if projection == "map_columns" else plain_tags,
            system_tag_columns=custom_names,
            source_id=source_id,
        )
        for source_id, value, keys in (
            ("a", "custom-z", (1, 2)),
            ("a" if same_source else "z", "custom-a", (2, 1)),
        )
    ]
    inputs: list[StreamProtocol] = list(sources)
    if projection is not None:
        operation = TIED_JOIN_PROJECTIONS[projection]
        inputs[0] = operation(sources[0])
        if project_both:
            inputs[1] = operation(sources[1])
        elif projection == "map_columns":
            # MapColumns requires plain tags. Give its data the tag role on
            # both sides before Join so their shared data columns can join.
            inputs[1] = sources[1].tag_by("d1", "d2")
    digests = [operand.pipeline_hash().to_hex() for operand in inputs]
    assert (digests[0] == digests[1]) == (projection is None or project_both)
    custom_fields = [f"{constants.SYSTEM_TAG_PREFIX}{name}" for name in custom_names]
    provenance = set(sources[0].keys(columns={"system_tags": True})[0]) - {
        *tags,
        *plain_tags,
        *custom_fields,
    }
    source_id, record_id = sorted(provenance, reverse=True)
    fields = [source_id, record_id, *custom_fields]
    expected: list[dict[str, str | int]] = []
    for key in (1, 2):
        operands = [
            (digests[0], sources[0].source_id, f"row_{key - 1}", "custom-z"),
            (digests[1], sources[1].source_id, f"row_{2 - key}", "custom-a"),
        ]
        row: dict[str, str | int] = {"k": key, "l": key + 2}
        for position, (digest, owner, record, custom) in enumerate(sorted(operands)):
            values = (owner, record, *((custom,) * len(custom_names)))
            for name, value in zip(fields, values, strict=True):
                row[f"{name}::{digest}:{position}"] = value
        expected.append(row)
    return inputs, expected


# Roles of a source's tags.
PLAIN = "plain"
DATA_TAGS = "data_tags"
MIXED = "mixed"
ROLES = (PLAIN, DATA_TAGS, MIXED)

# Layouts of a table: where the tag columns sit among the data columns.
TAGS_FIRST = "tags_first"
DATA_FIRST_REVERSED = "data_first_reversed"
INTERLEAVED = "interleaved"
LAYOUTS = (TAGS_FIRST, DATA_FIRST_REVERSED, INTERLEAVED)


@dataclass(frozen=True)
class Spec:
    """The columns of one source: tags, data, values and the plain tag of ``MIXED``."""

    source_id: str
    tags: tuple[str, ...]
    data: tuple[str, ...]
    columns: dict[str, "pa.Array[Any]"]
    mixed_plain: str

    def tag_orders(self) -> tuple[tuple[str, ...], ...]:
        """The declared order, its reverse, and (with three tags) a rotation."""
        orders = [self.tags, tuple(reversed(self.tags))]
        if len(self.tags) > 2:
            orders.append(self.tags[1:] + self.tags[:1])
        return tuple(orders)


def _array(values: list[Any], arrow_type: pa.DataType) -> "pa.Array[Any]":
    return pa.array(values, arrow_type)


# Six rows, each tag tuple once. ``t1`` and ``t2`` repeat on their own; ``d2`` holds a
# null (nullable); the other data columns hold none and are non-nullable.
MAIN = Spec(
    source_id="s",
    tags=("t1", "t2", "t3"),
    data=("d1", "d2", "d3"),
    columns={
        "t1": _array(["b", "a", "a", "b", "a", "b"], pa.large_string()),
        "t2": _array([2, 1, 2, 1, 1, 2], pa.int64()),
        "t3": _array([1, 2, 1, 2, 1, 2], pa.int64()),
        "d1": _array([10, 20, 30, 40, 50, 60], pa.int64()),
        "d2": _array([0.5, None, 2.5, 3.5, 4.5, None], pa.float64()),
        "d3": _array(["w", "x", "y", "z", "v", "u"], pa.large_string()),
    },
    mixed_plain="t2",
)

# Join partners. Each shares tags with ``MAIN`` and with each other, never a data name.
P = Spec(
    source_id="p",
    tags=("t1", "t2"),
    data=("p1", "p2"),
    columns={
        "t1": _array(["a", "b", "a", "b"], pa.large_string()),
        "t2": _array([2, 1, 1, 2], pa.int64()),
        "p1": _array([7, 8, 9, 6], pa.int64()),
        "p2": _array(["m", "n", "o", "q"], pa.large_string()),
    },
    mixed_plain="t1",
)
Q = Spec(
    source_id="q",
    tags=("t2", "t3"),
    data=("q1", "q2"),
    columns={
        "t2": _array([1, 2, 2, 1], pa.int64()),
        "t3": _array([2, 1, 2, 1], pa.int64()),
        "q1": _array([0.25, 0.75, 1.25, 1.75], pa.float64()),
        "q2": _array([100, 200, 300, 400], pa.int64()),
    },
    mixed_plain="t3",
)
R = Spec(
    source_id="r",
    tags=("t1",),
    data=("r1", "r2"),
    columns={
        "t1": _array(["b", "a"], pa.large_string()),
        "r1": _array([-1, -2], pa.int64()),
        "r2": _array(["rb", "ra"], pa.large_string()),
    },
    mixed_plain="t1",
)


@dataclass(frozen=True)
class Arrangement:
    """How a source presents its columns: tag order, table layout and tag roles."""

    tag_order: tuple[str, ...]
    layout: str
    roles: str

    @property
    def id(self) -> str:
        return f"{'-'.join(self.tag_order)}/{self.layout}/{self.roles}"


def arrangements(spec: Spec, roles: Sequence[str] = ROLES) -> list[Arrangement]:
    """Every tag order of ``spec.tag_orders()`` in every layout, for each role."""
    return [
        Arrangement(order, layout, role)
        for role in roles
        for order in spec.tag_orders()
        for layout in LAYOUTS
    ]


def _layout(spec: Spec, tag_order: tuple[str, ...], layout: str) -> list[str]:
    """The physical column order of the table."""
    if layout == TAGS_FIRST:
        return [*tag_order, *spec.data]
    if layout == DATA_FIRST_REVERSED:
        return [*reversed(spec.data), *reversed(tag_order)]
    if layout == INTERLEAVED:
        names: list[str] = []
        for i in range(max(len(tag_order), len(spec.data))):
            if i < len(spec.data):
                names.append(spec.data[i])
            if i < len(tag_order):
                names.append(tag_order[i])
        return names
    raise ValueError(f"unknown layout {layout!r}")


def make_source(
    spec: Spec,
    arrangement: Arrangement | None = None,
    *,
    source_id: str | None = None,
    rows: Sequence[int] | None = None,
) -> ArrowTableSource:
    """Build ``spec`` as an ``ArrowTableSource`` in ``arrangement``.

    Args:
        spec: The columns and values.
        arrangement: Tag order, layout and roles; default: declared order, tags
            first, plain tags.
        source_id: The source id; default ``spec.source_id``.
        rows: The row positions to keep, in this order; default every row.

    Returns:
        The source. A column is nullable exactly when it holds a null.
    """
    arrangement = arrangement or Arrangement(spec.tags, TAGS_FIRST, PLAIN)
    table = make_table(spec, arrangement, rows=rows)
    if arrangement.roles == PLAIN:
        tag_only: bool | list[str] = True
    elif arrangement.roles == DATA_TAGS:
        tag_only = []
    elif arrangement.roles == MIXED:
        tag_only = [spec.mixed_plain]
    else:
        raise ValueError(f"unknown roles {arrangement.roles!r}")
    return ArrowTableSource(
        table,
        tag_columns=list(arrangement.tag_order),
        source_id=source_id or spec.source_id,
        tag_only_columns=tag_only,
    )


def make_table(
    spec: Spec, arrangement: Arrangement, *, rows: Sequence[int] | None = None
) -> pa.Table:
    """Build the arranged Arrow input, marking only columns with nulls nullable."""
    names = _layout(spec, arrangement.tag_order, arrangement.layout)
    columns = {name: spec.columns[name] for name in names}
    if rows is not None:
        columns = {name: column.take(list(rows)) for name, column in columns.items()}
    schema = pa.schema(
        pa.field(name, column.type, nullable=column.null_count > 0)
        for name, column in columns.items()
    )
    return pa.table(list(columns.values()), schema=schema)


def row_fingerprint(
    tag: TagProtocol, data: DataProtocol, *, source_info: bool = True
) -> tuple[str, ...]:
    """What identifies one row regardless of column order: values, system tags, hashes.

    Args:
        tag: The row's tag.
        data: The row's data.
        source_info: Include the data's source info. A function's in-memory output
            names a fresh random record per computation, so a comparison of two
            computations leaves it out.
    """
    return (
        repr(sorted(tag.as_dict().items())),
        repr(sorted(data.as_dict().items())),
        repr(sorted(tag.system_tags().items())),
        tag.content_hash().to_string(),
        data.content_hash().to_string(),
        repr(sorted(data.source_info().items())) if source_info else "",
    )


def rows_fingerprint(
    rows: Sequence[Row], *, source_info: bool = True
) -> list[tuple[str, ...]]:
    """The rows' fingerprints, sorted: row order is not part of it."""
    return sorted(
        row_fingerprint(tag, data, source_info=source_info) for tag, data in rows
    )


def ordered_rows_fingerprint(rows: Sequence[Row]) -> list[tuple[str, ...]]:
    """``rows_fingerprint`` plus each row's column order, system-tag order and Arrow schemas.

    For comparing the async rows with the sync rows of one arrangement, where the
    column order must be the same too (as ``assert_equivalent`` in
    ``test_async_sync_equivalence.py``); across arrangements only the order-free
    ``rows_fingerprint`` must be.
    """
    return sorted(
        (
            *row_fingerprint(tag, data),
            repr(list(tag.keys())),
            repr(list(data.keys())),
            repr(list(tag.system_tags())),
            str(tag.arrow_schema(columns={"system_tags": True})),
            str(data.arrow_schema(columns={"source": True})),
        )
        for tag, data in rows
    )


def fingerprint(stream: StreamProtocol, *, source_info: bool = True) -> dict[str, Any]:
    """What must not depend on the input's arrangement or a set argument's order.

    Args:
        stream: An operator's result.
        source_info: Include each row's source info (see ``row_fingerprint``).

    Returns:
        The rows (``rows_fingerprint``), the content and pipeline hashes, and the
        sorted column names of the tag group (system tags included) and the data group.
    """
    tag_keys, data_keys = stream.keys(columns={"system_tags": True})
    return {
        "rows": rows_fingerprint(list(stream.iter_data()), source_info=source_info),
        "content_hash": stream.content_hash().to_string(),
        "pipeline_hash": stream.pipeline_hash().to_string(),
        "tag_names": sorted(tag_keys),
        "data_names": sorted(data_keys),
    }


def presentation(stream: StreamProtocol) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """The column order of each group: follows the input, enters no hash."""
    tag_keys, data_keys = stream.keys()
    return tuple(tag_keys), tuple(data_keys)


async def _run_async(
    op: StaticOutputOperatorPod, sources: Sequence[StreamProtocol]
) -> list[Row]:
    if isinstance(op, SemiJoin):
        op.validate_inputs(*sources)
    channels: list[Channel[Row]] = [Channel(buffer_size=64) for _ in sources]
    output: Channel[Row] = Channel(buffer_size=64)
    for stream, channel in zip(sources, channels):
        for row in stream.iter_data():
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
