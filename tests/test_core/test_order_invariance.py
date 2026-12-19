"""No operator result and no stream depends on the order of what is fed into it (ITL-1271).

Developer, November 18, 2026: "every operator outcomes and all streams are not sensitive
to tag / column orders fed into them UNLESS it is somehow explicitly expected". The places
where an order is meant to count are ``order_rules.ORDER_EXCEPTIONS``; nothing else may
depend on one.

Every operator exported by ``orcapod.operators``, every source and stream kind exported by
``orcapod.sources`` and ``orcapod.streams``, the function pod forms and ``SideEffectPod``
have a case here: ``test_every_exported_operator_has_a_case`` and
``test_every_exported_source_and_stream_kind_has_a_case`` fail for a new one without.

Each case is built over the inputs of ``several_items`` (three tags, three data columns) in
each role of the tags (plain, data-tags, mixed) and compared across:

* three arrangements of its input: the declared tag order with the tags first, the
  reversed tag order with the data first and reversed, a rotation of the tags interleaved
  with the data;
* the orders of the items of each argument that names several (identity, reversed and
  every other permutation of up to three items);
* the orders of the inputs of an operator that declares itself commutative.

What must be equal (``identity``): the content and pipeline hash, the operator's own
identity, the system-tag column names, the output schema as sets, and the rows as a
multiset (values, system tags and so record ids, tag and data hashes, source info), on the
sync and the async path; in a job also the nodes' hashes, the stored table paths and
stored rows, a ``DerivedSource`` over a node, and a saved and loaded job. What may follow
the input (presentation, ``column_placement``): the column order. Which rows ``head(n)``
shows is presentation that must not depend on tag order either (ITL-1270).

A case owned by an open issue is ``xfail(strict=True)`` naming it
(``order_rules.KNOWN_VIOLATIONS``): when the issue lands, remove the mark.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import itertools
import json
import operator
import os
import re
import sqlite3
import subprocess
import sys
import warnings
from collections.abc import Callable, Sequence
from contextlib import aclosing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.csv as pa_csv
import pytest

import orcapod
from tests.profiles import arrangements, is_quick

from orcapod import (
    Pipeline,
    PipelineJob,
    col,
    function_pod,
    operators,
    sources,
    streams,
)
from orcapod.channels import Channel
from orcapod.types.argument_groups import SymmetricGroup
from orcapod.core.nodes import OperatorJobNode, SourceJobNode
from orcapod.core.nodes.function_node import (
    PIPELINE_RECORDED_AT_COL,
    PIPELINE_RUN_ID_COL,
)
from orcapod.core.nodes.operator_node import OPERATOR_RECORDED_AT_COL
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import RestrictedAggregationWarning
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.system_constants import (
    OPERATOR_DB_SCHEMA_VERSION,
    PIPELINE_DB_SCHEMA_VERSION,
    constants,
)
from orcapod.types import Condition
from orcapod.operators import (
    AddTags,
    Batch,
    DropColumns,
    DropDataColumns,
    DropNulls,
    DropTagColumns,
    Explode,
    Filter,
    GroupBy,
    Index,
    Join,
    MapColumns,
    MapData,
    MapTags,
    MergeJoin,
    Rejoin,
    Pick,
    PolarsFilter,
    SelectColumns,
    SelectDataColumns,
    SelectTagColumns,
    SemiJoin,
    TagBy,
)
from orcapod.side_effects import SideEffectPod
from orcapod.sources import (
    ArrowTableSource,
    CachedSource,
    Constant,
    CSVSource,
    DBTableSource,
    DataFrameSource,
    DeltaTableSource,
    DerivedSource,
    DictSource,
    ListSource,
    PollingSource,
    PostgreSQLTableSource,
    SQLiteTableSource,
    SpiralDBTableSource,
)
from orcapod.types import CacheMode, Cursor

from .operators.several_items import (
    DATA_FIRST_REVERSED,
    DATA_TAGS,
    INTERLEAVED,
    MAIN,
    MIXED,
    PARALLEL_LISTS,
    PLAIN,
    ROLES,
    TAGS_FIRST,
    Arrangement,
    P,
    Q,
    Spec,
    _layout,
    make_source,
)
from .order_rules import KNOWN_VIOLATIONS, ORDER_EXCEPTIONS
from .sources.test_source_arrow_validation import _Connector, _PostgreSQLConnector
from tests.test_databases import fake_spiral_sdk

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore::orcapod.core.data_tags.DataTagMaterializationWarning"
    ),
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
    # PolarsFilter is built here on purpose; the warning of every construction is tested in
    # test_polars_filter_warning.py (ITL-1296).
    pytest.mark.filterwarnings("ignore::orcapod.errors.PolarsFilterWarning"),
]

# (tag order index, layout): the three tag orders (declared, reversed, a rotation) with the
# tags first, and the declared order in the two other layouts. One axis varies at a time,
# so a dependence on both cannot cancel out.
ARRANGEMENTS = (
    (0, TAGS_FIRST),
    (1, TAGS_FIRST),
    (2, TAGS_FIRST),
    (0, DATA_FIRST_REVERSED),
    (0, INTERLEAVED),
)
LAYOUTS = (TAGS_FIRST, DATA_FIRST_REVERSED, INTERLEAVED)


def xfail(issue: str) -> pytest.MarkDecorator:
    """The strict expected-failure mark of a case owned by ``issue``.

    Only a failed comparison is the expected failure (``raises=AssertionError``): an
    error while building, running or loading fails the test as usual.
    """
    return pytest.mark.xfail(
        strict=True,
        raises=AssertionError,
        reason=f"{issue}: {KNOWN_VIOLATIONS[issue]}",
    )


# ── inputs ──────────────────────────────────────────────────────────────────

# MergeJoin merges every data column: the rows of MAIN without a null and other values.
# It is ordered (ITL-1281): its argument order is an input, never a tie.
NON_NULL_ROWS = [0, 2, 3, 4]
MAIN_OTHER = Spec(
    source_id="s2",
    tags=MAIN.tags,
    data=MAIN.data,
    columns={
        **{tag: MAIN.columns[tag] for tag in MAIN.tags},
        "d1": pa.array([60, 55, 45, 35, 25, 15], pa.int64()),
        "d2": pa.array([9.5, None, 7.5, 6.5, 5.5, 1.5], pa.float64()),
        "d3": pa.array(["a", "b", "c", "d", "e", "f"], pa.large_string()),
    },
    mixed_plain=MAIN.mixed_plain,
)
# ``dict[str, int]`` (as the type converter stores it) and ``list[int]`` columns for
# Pick and Index.
_KV = pa.large_list(pa.struct([("key", pa.large_string()), ("value", pa.int64())]))
NESTED = Spec(
    source_id="n",
    tags=MAIN.tags,
    data=("d1", "d4", "d5"),
    columns={
        **{tag: MAIN.columns[tag] for tag in MAIN.tags},
        "d1": MAIN.columns["d1"],
        "d4": pa.array(
            [
                [{"key": "speed", "value": i}, {"key": "size", "value": 9 - i}]
                for i in range(6)
            ],
            _KV,
        ),
        "d5": pa.array(
            [[i, i + 1, i + 2] for i in range(6)], pa.large_list(pa.int64())
        ),
    },
    mixed_plain=MAIN.mixed_plain,
)


def source(
    spec: Spec, role: str, order: int, layout: str, rows: list[int] | None = None
) -> ArrowTableSource:
    """``spec`` with its ``order``-th tag order, in ``layout`` and ``role``."""
    orders = spec.tag_orders()
    return make_source(
        spec, Arrangement(orders[order % len(orders)], layout, role), rows=rows
    )


def table(spec: Spec, order: int, layout: str) -> pa.Table:
    """The table of ``spec`` laid out as ``make_source`` lays it out."""
    names = _layout(spec, spec.tag_orders()[order], layout)
    columns = {name: spec.columns[name] for name in names}
    schema = pa.schema(
        pa.field(name, column.type, nullable=column.null_count > 0)
        for name, column in columns.items()
    )
    return pa.table(list(columns.values()), schema=schema)


def tag_only(spec: Spec, role: str) -> bool | list[str]:
    """``tag_only_columns`` of ``role``."""
    return {PLAIN: True, DATA_TAGS: [], MIXED: [spec.mixed_plain]}[role]


# ── what is compared ────────────────────────────────────────────────────────

# A function result's source-info token, and its stored ``_source_<output>`` column, hold a
# random record id (uuid7), new on each computation: not an order effect.
_RANDOM_ID = re.compile(r"::[0-9a-f]{32}::")


def _masked(value: Any) -> str:
    return _RANDOM_ID.sub("::<uuid7>::", repr(value))


def row_identity(rows: Sequence[tuple[Any, Any]]) -> list[tuple[str, ...]]:
    """Each row's values, system tags, tag and data hashes and source info; sorted."""
    return sorted(
        (
            repr(sorted(tag.as_dict().items())),
            repr(sorted(data.as_dict().items())),
            repr(sorted(tag.system_tags().items())),
            tag.content_hash().to_string(),
            data.content_hash().to_string(),
            _masked(sorted(data.source_info().items())),
        )
        for tag, data in rows
    )


def identity(stream: Any) -> dict[str, Any]:
    """What must not depend on any order: hashes, names, schema as sets, rows."""
    tag_keys, _ = stream.keys()
    all_tags, _ = stream.keys(columns={"system_tags": True})
    tag_schema, data_schema = stream.output_schema()
    return {
        "content_hash": stream.content_hash().to_string(),
        "pipeline_hash": stream.pipeline_hash().to_string(),
        "node_hash": stream.node_hash().to_string(),
        "system_tag_names": sorted(k for k in all_tags if k not in tag_keys),
        "output_schema": (
            sorted((k, repr(t)) for k, t in tag_schema.items()),
            sorted((k, repr(t)) for k, t in data_schema.items()),
        ),
        "rows": row_identity(list(stream.iter_data())),
    }


async def _run_async(producer: Any, upstreams: Sequence[Any]) -> list[Any]:
    channels = [Channel(buffer_size=64) for _ in upstreams]
    output = Channel(buffer_size=64)
    for upstream, channel in zip(upstreams, channels):
        for row in upstream.iter_data():
            await channel.writer.send(row)
        await channel.writer.close()
    readers = [channel.reader for channel in channels]
    if "input_pipeline_hashes" in inspect.signature(producer.async_execute).parameters:
        await producer.async_execute(
            readers,
            output.writer,
            input_pipeline_hashes=[s.pipeline_hash() for s in upstreams],
        )
    else:
        await producer.async_execute(readers, output.writer)
    return await output.reader.collect()


def with_async(stream: Any) -> dict[str, Any]:
    """``identity`` plus the async rows, which must equal the sync rows."""
    result = identity(stream)
    rows = asyncio.run(_run_async(stream.producer, list(stream.upstreams)))
    assert row_identity(rows) == result["rows"], "async rows differ from sync rows"
    return result


def assert_all_equal(results: dict[str, dict[str, Any]]) -> None:
    """Every variant's result equals the first one's, naming the element that differs."""
    (first_id, first), *others = results.items()
    for variant_id, result in others:
        # An element only one variant has (an extra stored table) is a difference too.
        assert result.keys() == first.keys(), (
            f"elements differ: {first_id} vs {variant_id}: "
            f"{sorted(result.keys() ^ first.keys())}"
        )
        for name, value in first.items():
            assert result[name] == value, f"{name} differs: {first_id} vs {variant_id}"


# ── operators ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class OperatorCase:
    """An exported operator over ``inputs``, built from its argument's items.

    Attributes:
        label: The case's id.
        make: Builds the operator from the argument's items (``None`` for no argument).
        items: The items of the argument that names several, permuted by the test.
        inputs: The input specs.
        rows: The input rows to keep (``None``: every row).
        roles: The tag roles the operator accepts.
        arrangement_issue: The open issue whose cases fail across arrangements.
        argument_issue: The open issue whose cases fail across argument orders.
    """

    label: str
    make: Callable[[Any], StaticOutputOperatorPod]
    items: tuple[Any, ...] | None = None
    inputs: tuple[Spec, ...] = (MAIN,)
    rows: list[int] | None = None
    roles: tuple[str, ...] = ROLES
    arrangement_issue: str | None = None
    argument_issue: str | None = None

    def build(self, items: Sequence[Any] | None = None) -> StaticOutputOperatorPod:
        return self.make(self.items if items is None else items)

    def sources(self, role: str, order: int, layout: str) -> list[Any]:
        return [source(spec, role, order, layout, self.rows) for spec in self.inputs]


def _names(cls: Callable[..., Any]) -> Callable[[Any], Any]:
    return lambda items: cls(list(items))


def _mapping(cls: Callable[..., Any]) -> Callable[[Any], Any]:
    return lambda items: cls(dict(items))


def _plain(make: Callable[[], Any]) -> Callable[[Any], Any]:
    return lambda _items: make()


def _rejoin_branches(_items: Any) -> Any:
    """Rejoin two branches of one source (ITL-1336): ``d1`` and ``d3`` in one, ``d2`` in
    the other, its data-tags in both."""

    def apply(source: Any, *, label: str | None = None) -> Any:
        tags, data = source.keys()
        data_tags = [name for name in data if name in tags]
        return Rejoin()(
            source.select_data_columns([*data_tags, "d1", "d3"]),
            source.select_data_columns([*data_tags, "d2"]),
            label=label,
        )

    return apply


# Every name of ``orcapod.operators`` that is an operator: one or more cases each.
OPERATOR_CASES: dict[str, tuple[OperatorCase, ...]] = {
    "Join": (OperatorCase("join", _plain(Join), inputs=(MAIN, P, Q)),),
    "MergeJoin": (
        OperatorCase(
            "merge_join",
            _plain(MergeJoin),
            inputs=(MAIN, MAIN_OTHER),
            rows=NON_NULL_ROWS,
        ),
    ),
    "SemiJoin": (OperatorCase("semi_join", _plain(SemiJoin), inputs=(MAIN, P)),),
    "Rejoin": (OperatorCase("rejoin_branches", _rejoin_branches),),
    "MapTags": (
        OperatorCase(
            "map_tags", _mapping(MapTags), (("t1", "u1"), ("t2", "u2"), ("t3", "u3"))
        ),
    ),
    "MapData": (
        OperatorCase(
            "map_data", _mapping(MapData), (("d1", "e1"), ("d2", "e2"), ("d3", "e3"))
        ),
    ),
    # MapColumns is refused with data-tags (ITL-1022).
    "MapColumns": (
        OperatorCase(
            "map_columns",
            _mapping(MapColumns),
            (("t1", "u1"), ("d2", "e2"), ("t3", "u3")),
            roles=(PLAIN,),
        ),
    ),
    "Batch": (OperatorCase("batch", _plain(lambda: Batch(batch_size=4))),),
    Explode.__name__: (
        OperatorCase(
            "explode_index",
            lambda names: Explode(*names, index_tag="part"),
            ("d1", "d2", "t2"),
            inputs=(PARALLEL_LISTS,),
        ),
        OperatorCase(
            "explode_tag",
            lambda names: Explode(*names, tag_from="t2"),
            ("d1", "d2"),
            inputs=(PARALLEL_LISTS,),
        ),
        OperatorCase(
            "explode_promoted_data_tag",
            lambda names: Explode(*names, tag_from="d2"),
            ("d1", "t2"),
            inputs=(PARALLEL_LISTS,),
        ),
    ),
    "GroupBy": (
        OperatorCase("group_by_t1_t2", _names(GroupBy), ("t1", "t2")),
        # Two tags outside the key order the members, in name order (ITL-1226).
        OperatorCase("group_by_t1", _plain(lambda: GroupBy("t1"))),
    ),
    "SelectTagColumns": (
        OperatorCase("select_tag_columns", _names(SelectTagColumns), ("t1", "t3")),
    ),
    "SelectDataColumns": (
        OperatorCase("select_data_columns", _names(SelectDataColumns), ("d1", "d3")),
    ),
    "DropTagColumns": (
        OperatorCase("drop_tag_columns", _names(DropTagColumns), ("t1", "t3")),
    ),
    "DropDataColumns": (
        OperatorCase("drop_data_columns", _names(DropDataColumns), ("d1", "d3")),
    ),
    "SelectColumns": (
        OperatorCase("select_columns", _names(SelectColumns), ("t1", "d3", "t3", "d1")),
    ),
    "DropColumns": (OperatorCase("drop_columns", _names(DropColumns), ("t1", "d3")),),
    "PolarsFilter": (
        OperatorCase(
            "polars_filter_constraints",
            lambda items: PolarsFilter(constraints=dict(items)),
            (("t1", "a"), ("t2", 1)),
        ),
        OperatorCase(
            "polars_filter_predicates",
            lambda items: PolarsFilter(predicates=list(items)),
            (pl.col("d1") > 10, pl.col("t3") == 1),
            argument_issue="ITL-1247",
        ),
    ),
    "Filter": (
        # Positional conditions on a tag, a data column and every role.
        OperatorCase(
            "filter_conditions",
            lambda items: Filter(Condition.of(*items)),
            (col("t1") == "a", col("d1") > 10, col("t3").is_in([1, 2])),
        ),
        # Keywords.
        OperatorCase(
            "filter_keywords",
            lambda items: Filter(Condition.of(**dict(items))),
            (("t1", "a"), ("t2", 1)),
        ),
        # The values of is_in.
        OperatorCase(
            "filter_is_in_values",
            lambda items: Filter(col("d1").is_in(list(items))),
            (20, 30, 50),
        ),
        # The operands of |.
        OperatorCase(
            "filter_or_operands",
            lambda items: Filter(functools.reduce(operator.or_, items)),
            (col("t2") == 2, col("d2").is_null(), col("d3") == "x"),
        ),
    ),
    "DropNulls": (
        OperatorCase("drop_nulls_named", _names(DropNulls), ("d2", "t2", "d1")),
        OperatorCase("drop_nulls_all", _plain(DropNulls)),
    ),
    "AddTags": (
        OperatorCase(
            "add_tags",
            _mapping(AddTags),
            (("x", 1), ("y", "z")),
        ),
    ),
    "Pick": (
        OperatorCase("pick", _plain(lambda: Pick("d4", "speed")), inputs=(NESTED,)),
    ),
    "Index": (OperatorCase("index", _plain(lambda: Index("d5", 1)), inputs=(NESTED,)),),
    "TagBy": (OperatorCase("tag_by", _names(TagBy), ("d3", "d1")),),
}


def _operator_names() -> set[str]:
    return {
        name
        for name in operators.__all__
        if inspect.isclass(obj := getattr(operators, name))
        and issubclass(obj, StaticOutputOperatorPod)
    }


def test_every_exported_operator_has_a_case() -> None:
    """A new operator fails here until it has a case in ``OPERATOR_CASES``."""
    assert _operator_names() == set(OPERATOR_CASES)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(case, id=case.label)
        for cases in OPERATOR_CASES.values()
        for case in cases
    ]
    + [
        pytest.param(
            OperatorCase(
                "polars_filter_true", _plain(lambda: PolarsFilter(predicates=[True]))
            ),
            id="polars_filter_true",
        ),
    ],
)
def test_every_operator_keeps_its_identity_chains_after_job_load(
    case: OperatorCase, tmp_path: Path
) -> None:
    """Run, save, and load each operator over sources the job can restore."""
    from deltalake import write_deltalake

    inputs: list[StreamProtocol] = []
    for spec in case.inputs:
        rows = table(spec, 0, TAGS_FIRST)
        if case.rows is not None:
            rows = rows.take(case.rows)
        if spec is NESTED or spec is PARALLEL_LISTS:
            # CSV cannot represent these operators' nested inputs.
            path = tmp_path / spec.source_id
            write_deltalake(str(path), rows)
            source_type = DeltaTableSource
        else:
            path = tmp_path / f"{spec.source_id}.csv"
            pa_csv.write_csv(rows, path)
            source_type = CSVSource
        inputs.append(
            source_type(
                str(path),
                tag_columns=list(spec.tags),
                tag_only_columns=True,
                source_id=spec.source_id,
            )
        )

    job = PipelineJob(name="operator_identity", database=InMemoryArrowDatabase())
    with job:
        _ = case.build()(*inputs, label="step")
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=job.database)
    original, restored = job.nodes["step"], loaded.nodes["step"]

    assert isinstance(original, OperatorJobNode)
    assert isinstance(restored, OperatorJobNode)
    assert restored.pipeline_hash() == original.pipeline_hash()
    assert restored.content_hash() == original.content_hash()
    assert restored.source_chain() == original.source_chain()
    assert restored.name_chain() == original.name_chain()
    assert restored.node_hash() == original.node_hash()


def _operator_params(issue_of: Callable[[OperatorCase], str | None]) -> list[Any]:
    return [
        pytest.param(
            case,
            role,
            id=f"{case.label}/{role}",
            marks=[xfail(issue)] if (issue := issue_of(case)) else [],
        )
        for cases in OPERATOR_CASES.values()
        for case in cases
        for role in case.roles
    ]


@pytest.mark.parametrize(
    ("case", "role"), _operator_params(lambda c: c.arrangement_issue)
)
def test_an_operator_does_not_depend_on_the_arrangement_of_its_inputs(
    case: OperatorCase, role: str
) -> None:
    """Tag order and table layout change no hash, name, schema or row; sync and async."""
    assert_all_equal(
        {
            f"{order}/{layout}": with_async(
                case.build()(*case.sources(role, order, layout))
            )
            for order, layout in ARRANGEMENTS
        }
    )


def _permutations(items: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    """Every permutation of up to three items; else identity, reversed and a rotation."""
    if len(items) <= 3:
        return list(arrangements(items))
    return [items, tuple(reversed(items)), items[1:] + items[:1]]


@pytest.mark.parametrize(
    ("case", "role"),
    [
        param
        for param in _operator_params(lambda c: c.argument_issue)
        if param.values[0].items is not None
    ],
)
def test_the_order_of_an_argument_that_names_several_changes_nothing(
    case: OperatorCase, role: str
) -> None:
    """Names, mapping entries, keywords, predicates: their order changes nothing.

    Not even the result's column order, nor the operator's own identity.
    """
    assert case.items is not None
    results = {}
    for items in _permutations(case.items):
        op = case.build(items)
        stream = op(*case.sources(role, 0, TAGS_FIRST))
        results[repr(items)] = {
            **with_async(stream),
            "operator_identity": op.content_hash().to_string(),
            "keys": stream.keys(),
        }
    assert_all_equal(results)


def _commutative_cases() -> list[Any]:
    return [
        pytest.param(case, role, id=f"{case.label}/{role}")
        for cases in OPERATOR_CASES.values()
        for case in cases
        for role in case.roles
        if len(case.inputs) > 1
        and isinstance(case.build().argument_symmetry([]), (frozenset, SymmetricGroup))
    ]


@pytest.mark.parametrize(("case", "role"), _commutative_cases())
def test_the_order_of_the_inputs_of_a_commutative_operator_changes_nothing(
    case: OperatorCase, role: str
) -> None:
    inputs = case.sources(role, 0, TAGS_FIRST)
    assert_all_equal(
        {
            repr([s.source_id for s in order]): with_async(case.build()(*order))
            for order in itertools.permutations(inputs)
        }
    )


def test_tied_join_diamond_keeps_each_branch_together() -> None:
    """The outer Join keeps (0, a, z) and (0, b, c) as intact cohorts."""
    table = pa.table({"k": [1, 2]})
    shared, a, b, c, z = [
        ArrowTableSource(table, tag_columns=["k"], source_id=name)
        for name in ("0", "a", "b", "c", "z")
    ]
    results = {}
    for left in itertools.permutations((shared, a, z)):
        for right in itertools.permutations((shared, b, c)):
            branches = (Join()(*left), Join()(*right))
            assert branches[0].pipeline_hash() == branches[1].pipeline_hash()
            digest = branches[0].pipeline_hash().to_hex()
            branch_values = [
                sorted(
                    str(value)
                    for name, value in tag.system_tags().items()
                    if name.startswith("_tag_source_id::")
                )
                for branch in branches
                for tag, _ in itertools.islice(branch.iter_data(), 1)
            ]
            for reverse in (False, True):
                joined = Join()(*(branches[::-1] if reverse else branches))
                for tag, _ in joined.iter_data():
                    cohorts = [
                        sorted(
                            str(value)
                            for name, value in tag.system_tags().items()
                            if name.startswith("_tag_source_id::")
                            and name.endswith(f"::{digest}:{i}")
                        )
                        for i in range(2)
                    ]
                    assert cohorts == branch_values
                results[str(len(results))] = with_async(joined)
    assert len(results) == 72
    assert_all_equal(results)


def test_the_commutative_case_is_the_join() -> None:
    """``Join`` declares itself commutative; ``SemiJoin`` and ``MergeJoin`` (ITL-1281)
    are ordered."""
    assert {p.values[0].label for p in _commutative_cases()} == {"join"}
    two = [source(MAIN, PLAIN, 0, TAGS_FIRST), source(P, PLAIN, 0, TAGS_FIRST)]
    assert isinstance(SemiJoin().argument_symmetry(two), tuple)
    assert isinstance(MergeJoin().argument_symmetry(two), tuple)


# ── sources, streams and pods ───────────────────────────────────────────────


@function_pod(output_keys="out")
def combine(d1: int, d3: str) -> str:
    """Join a number and a string; reads two data columns."""
    return f"{d3}{d1}"


@function_pod(output_keys="joined")
def across(d1: int, p1: int) -> int:
    """Combine a column of ``MAIN`` with one of ``P``: a pod over two inputs."""
    return d1 * 100 + p1


def notify(ctx: Any, d1: int, d3: str) -> None:
    """A side effect that does nothing outside Orcapod."""


class _OneBatch:
    """A polling implementation that serves one table, once."""

    def __init__(self, batch: pa.Table) -> None:
        self._batch = batch

    def identity(self) -> Any:
        return ("order_invariance_polling", 1)

    def to_config(self) -> dict[str, Any] | None:
        return None

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> _OneBatch:
        raise NotImplementedError

    def schema(self) -> Any:
        return None

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        return cursor is None or cursor.value == 0

    async def fetch(self, cursor: Cursor[int] | None = None) -> tuple[Cursor[int], Any]:
        if cursor is not None and cursor.value > 0:
            return Cursor(value=1), {}
        return Cursor(value=1), self._batch

    async def close(self) -> None:
        pass


@dataclass(frozen=True)
class StreamCase:
    """A source, stream or pod form built in one arrangement.

    Attributes:
        label: The case's id.
        build: ``(role, tag order index, layout, tmp_path) -> stream``.
        roles: The tag roles it is built in.
        issue: The open issue whose cases fail across arrangements, per role.
        with_async: Whether its producer has an async path to compare.
    """

    label: str
    build: Callable[[str, int, str, Path], Any]
    roles: tuple[str, ...] = ROLES
    issue: dict[str, str] = field(default_factory=dict)
    with_async: bool = False


def _arrow_source(role: str, order: int, layout: str, _tmp: Path, **kw: Any) -> Any:
    return ArrowTableSource(
        table(MAIN, order, layout),
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
        **kw,
    )


def _dict_source(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return DictSource(
        table(MAIN, order, layout).to_pylist(),
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
    )


def _data_frame_source(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return DataFrameSource(
        pl.from_arrow(table(MAIN, order, layout)),
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
    )


def _list_source(_role: str, order: int, _layout: str, _tmp: Path) -> Any:
    rows = table(MAIN, 0, TAGS_FIRST).to_pylist()
    tags = MAIN.tag_orders()[order]
    return ListSource(
        "d1",
        [row["d1"] for row in rows],
        tag_function=lambda _element, i: {t: rows[i][t] for t in tags},
        expected_tag_keys=list(tags),
    )


def _constant(_role: str, order: int, layout: str, _tmp: Path) -> Any:
    """A Constant of three values, given in an order the arrangement picks (ITL-2213)."""
    names = ["threshold", "mode", "flag"]
    names = names[order:] + names[:order]
    if layout != TAGS_FIRST:
        names.reverse()
    values: dict[str, Any] = {"threshold": 0.5, "mode": "fast", "flag": True}
    return Constant("params", **{name: values[name] for name in names})


def _csv_source(role: str, order: int, layout: str, tmp: Path) -> Any:
    path = tmp / "rows.csv"  # one path: the location-based default id is the same
    pa_csv.write_csv(table(MAIN, order, layout), path)
    return CSVSource(
        str(path),
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
    )


def _delta_source(role: str, order: int, layout: str, tmp: Path) -> Any:
    from deltalake import write_deltalake

    path = tmp / f"delta_{order}_{layout}"
    write_deltalake(str(path), table(MAIN, order, layout))
    return DeltaTableSource(
        path,
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
        source_id="delta",
    )


_SQL_TYPES = {
    "t1": "TEXT",
    "t2": "INTEGER",
    "t3": "INTEGER",
    "d1": "INTEGER",
    "d2": "REAL",
    "d3": "TEXT",
}


def _sqlite_source(role: str, order: int, layout: str, tmp: Path) -> Any:
    # The primary key (the record-id key order, an exception) is declared in one order.
    path = tmp / f"rows_{order}_{layout}.sqlite"
    rows = table(MAIN, order, layout)
    with sqlite3.connect(path) as conn:
        columns = ", ".join(f"{n} {_SQL_TYPES[n]}" for n in rows.column_names)
        conn.execute(f"CREATE TABLE m ({columns}, PRIMARY KEY (t1, t2, t3))")
        conn.executemany(
            f"INSERT INTO m VALUES ({', '.join('?' for _ in rows.column_names)})",
            [tuple(r.values()) for r in rows.to_pylist()],
        )
    conn.close()
    return SQLiteTableSource(
        path,
        "m",
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
        source_id="sqlite",
    )


def _polling_source(role: str, order: int, layout: str, _tmp: Path) -> Any:
    stream = PollingSource(
        _OneBatch(table(MAIN, order, layout)),
        tag_columns=list(MAIN.tag_orders()[order]),
        tag_only_columns=tag_only(MAIN, role),
        record_id_columns=list(MAIN.tags),
    )
    tags, data = stream.keys()
    expected = {
        PLAIN: set(),
        DATA_TAGS: set(MAIN.tags),
        MIXED: set(MAIN.tags) - {MAIN.mixed_plain},
    }[role]
    assert set(tags).intersection(data) == expected
    return stream


def _cached_source(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return CachedSource(
        source(MAIN, role, order, layout), cache_database=InMemoryArrowDatabase()
    )


def _bound_source_proxy(role: str, order: int, layout: str, _tmp: Path) -> Any:
    delegate = source(MAIN, role, order, layout)
    tags, data = delegate.output_schema()
    proxy = SourceProxy(
        delegate.source_id,
        delegate.content_hash().to_string(),
        delegate.pipeline_hash().to_string(),
        tags,
        data,
    )
    proxy.bind(delegate)
    return proxy


def _derived_source(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return DerivedSource(
        source(MAIN, role, order, layout),
        tags_as_data={"t1": "x1", "t3": "x3"},
        source_id="with_tags_as_data",
    )


def _raw_stream(role: str, order: int, layout: str, _tmp: Path) -> Any:
    tags = list(MAIN.tag_orders()[order])
    data_tags = {
        PLAIN: [],
        DATA_TAGS: tags,
        MIXED: [t for t in tags if t != MAIN.mixed_plain],
    }[role]
    return ArrowTableStream(
        table(MAIN, order, layout), tag_columns=tags, data_tags=data_tags
    )


def _pod_call(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return combine.pod(source(MAIN, role, order, layout))


def _pod_process(role: str, order: int, layout: str, _tmp: Path) -> Any:
    selected = source(MAIN, role, order, layout).select_data_columns(["d1", "d3"])
    return combine.pod.process(selected)


def _pod_two_inputs(role: str, order: int, layout: str, _tmp: Path) -> Any:
    return across.pod(source(MAIN, role, order, layout), source(P, role, order, layout))


def _side_effect(role: str, order: int, layout: str, _tmp: Path) -> Any:
    selected = source(MAIN, role, order, layout).select_data_columns(["d1", "d3"])
    return SideEffectPod(notify)(selected)


STREAM_CASES: tuple[StreamCase, ...] = (
    StreamCase(
        "arrow_table_source_given_id", lambda *a: _arrow_source(*a, source_id="s")
    ),
    StreamCase("arrow_table_source_default_id", _arrow_source),
    StreamCase("dict_source", _dict_source),
    StreamCase("data_frame_source", _data_frame_source),
    StreamCase("list_source", _list_source, roles=(PLAIN,)),
    # No tag column: an arrangement is the order the values are given in.
    StreamCase("constant", _constant, roles=(PLAIN,)),
    StreamCase("csv_source", _csv_source),
    StreamCase("delta_table_source", _delta_source),
    StreamCase("sqlite_table_source", _sqlite_source),
    StreamCase("polling_source", _polling_source),
    StreamCase("cached_source", _cached_source),
    StreamCase("bound_source_proxy", _bound_source_proxy),
    StreamCase("derived_source_tags_as_data", _derived_source),
    StreamCase("raw_arrow_table_stream", _raw_stream),
    StreamCase("function_pod_call", _pod_call, with_async=True),
    StreamCase("function_pod_process", _pod_process, with_async=True),
    StreamCase("function_pod_two_inputs", _pod_two_inputs, with_async=True),
    # Its async path delivers: tested in a job (test_a_job_...).
    StreamCase("side_effect_pod", _side_effect),
)

# The kinds of ``orcapod.sources`` and ``orcapod.streams`` and the case that covers each,
# or why none applies. A new kind fails ``test_every_exported_source_and_stream_kind_has_a_case``.
KIND_CASES: dict[str, str] = {
    "ArrowTableSource": "arrow_table_source_given_id",
    "DictSource": "dict_source",
    "DataFrameSource": "data_frame_source",
    "ListSource": "list_source",
    "Constant": "constant",
    "CSVSource": "csv_source",
    "DeltaTableSource": "delta_table_source",
    "SQLiteTableSource": "sqlite_table_source",
    "PollingSource": "polling_source",
    "CachedSource": "cached_source",
    "SourceProxy": "bound_source_proxy",
    "DerivedSource": "derived_source_tags_as_data",  # plain: test_plain_derived_source_...
    "ArrowTableStream": "raw_arrow_table_stream",
}
NOT_APPLICABLE: dict[str, str] = {
    "RootSource": "the abstract base of every source",
    "StreamBase": "the abstract base of every stream",
    "StreamView": "exposes its table and has no sync or async datagram iterator",
}
CONNECTOR_KINDS = (DBTableSource, PostgreSQLTableSource, SpiralDBTableSource)


def _kind_names() -> set[str]:
    from orcapod.core.sources.base import RootSource
    from orcapod.core.streams.base import StreamBase
    from orcapod.core.streams.view import StreamView

    names = set()
    for module in (sources, streams):
        for name in module.__all__:
            obj = getattr(module, name)
            if inspect.isclass(obj) and issubclass(
                obj, (RootSource, StreamBase, StreamView)
            ):
                names.add(name)
    return names


def test_every_exported_source_and_stream_kind_has_a_case() -> None:
    """A new source or stream kind fails here until it has a case (or a reason)."""
    tested = set(KIND_CASES) | {kind.__name__ for kind in CONNECTOR_KINDS}
    assert _kind_names() == tested | set(NOT_APPLICABLE)
    assert not tested & set(NOT_APPLICABLE)
    labels = {case.label for case in STREAM_CASES}
    assert set(KIND_CASES.values()) <= labels


def _stream_params() -> list[Any]:
    return [
        pytest.param(
            case,
            role,
            id=f"{case.label}/{role}",
            marks=[xfail(case.issue[role])] if role in case.issue else [],
        )
        for case in STREAM_CASES
        for role in case.roles
    ]


@pytest.mark.parametrize(("case", "role"), _stream_params())
def test_a_source_stream_or_pod_does_not_depend_on_the_arrangement_of_its_input(
    case: StreamCase, role: str, tmp_path: Path
) -> None:
    """Tag order and table layout change no hash, source id, name, schema or row."""
    results = {}
    for order, layout in ARRANGEMENTS:
        stream = case.build(role, order, layout, tmp_path)
        result = with_async(stream) if case.with_async else identity(stream)
        if hasattr(stream, "source_id"):
            result["source_id"] = stream.source_id
        results[f"{order}/{layout}"] = result
    assert_all_equal(results)


async def _iter_async_rows(stream: Any, count: int) -> list[Any]:
    async with aclosing(stream.async_iter_data()) as rows:
        if isinstance(stream, PollingSource):
            # Polling subscriptions are live. Read the rows of the finite snapshot.
            async with asyncio.timeout(5):
                return [await anext(rows) for _ in range(count)]
        return [row async for row in rows]


def _assert_stream_and_row_fields(stream: Any, *, native_async: bool) -> None:
    columns = {"system_tags": True, "source": True}
    table = stream.as_table(columns=columns)
    user_tags, data_names = stream.keys()
    tag_names = set(user_tags) | {
        name
        for name in table.column_names
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    }
    token_fields = {
        field.name: field
        for field in table.schema
        if field.name.startswith(constants.SOURCE_PREFIX)
    }
    assert all(field.nullable for field in token_fields.values())
    assert all(
        field.nullable
        for field in stream.arrow_schema()
        if field.name.startswith(constants.SOURCE_PREFIX)
    )
    sync_rows = list(stream.iter_data())
    async_rows = asyncio.run(
        _run_async(stream.producer, list(stream.upstreams))
        if native_async
        else _iter_async_rows(stream, table.num_rows)
    )
    for path, rows in (("sync", sync_rows), ("async", async_rows)):
        assert len(rows) == table.num_rows, path
        for tag, data in rows:
            tag_table, data_table = tag.as_table(columns=columns), data.as_table()
            assert set(tag_table.column_names) == tag_names, path
            assert set(data_table.column_names) == set(data_names), path
            tokens = data.source_info_table().schema
            assert set(tokens.names) == token_fields.keys(), path
            assert all(
                field.equals(token_fields[field.name], check_metadata=True)
                for field in tokens
            ), path
            for row_table in (tag_table, data_table):
                expected = table.select(row_table.column_names).schema
                assert row_table.schema.equals(expected, check_metadata=True), (
                    path,
                    row_table.schema,
                    expected,
                )


@pytest.mark.parametrize(
    "case", [*STREAM_CASES], ids=[case.label for case in STREAM_CASES]
)
def test_stream_and_rows_agree_on_tag_data_and_token_fields(
    case: StreamCase, tmp_path: Path
) -> None:
    """Compare row fields to the table in both modes across tag orders and layouts.

    Connector-backed kinds have their own fixture below. The only exclusions
    are the abstract RootSource and StreamBase, StreamView (table only), and
    the unbound form of SourceProxy (cannot read rows).
    The standalone SideEffectPod exposes the stream iterator. Async delivery
    through the job executor is exercised by the job tests below.
    """
    for order, layout in ARRANGEMENTS:
        stream = case.build(case.roles[0], order, layout, tmp_path)
        _assert_stream_and_row_fields(stream, native_async=case.with_async)


@pytest.mark.parametrize("kind", CONNECTOR_KINDS, ids=lambda kind: kind.__name__)
def test_database_stream_and_rows_agree_on_tag_data_and_token_fields(
    kind: type[DBTableSource] | type[SpiralDBTableSource],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """DB and PostgreSQL use a connector double. SpiralDB scans a local SDK fake."""
    for i, (order, layout) in enumerate(ARRANGEMENTS):
        raw = table(MAIN, order, layout)
        tags = MAIN.tag_orders()[order]
        if kind is SpiralDBTableSource:
            with fake_spiral_sdk.install(tmp_path / str(i)):
                external = fake_spiral_sdk.ExternalProject("project").create_table(
                    "default.rows",
                    key_schema=raw.select(MAIN.tags).schema,
                )
                external.write(raw)
                external.record(raw.schema)
                stream = SpiralDBTableSource(
                    "project",
                    "rows",
                    tag_columns=tags,
                    tag_only_columns=True,
                )
                _assert_stream_and_row_fields(stream, native_async=False)
        else:
            # The shared fixture defaults to a different key; use this table's key.
            if kind is PostgreSQLTableSource:
                monkeypatch.setattr(
                    "orcapod.core.sources.postgresql_table_source.PostgreSQLConnector",
                    lambda dsn: _PostgreSQLConnector(raw, dsn),
                )
                stream = PostgreSQLTableSource(
                    "postgresql://localhost/test",
                    "rows",
                    tag_columns=tags,
                    tag_only_columns=True,
                    record_id_columns=MAIN.tags,
                )
            else:
                stream = DBTableSource(
                    _Connector(raw),
                    "rows",
                    tag_columns=tags,
                    source_id="rows",
                    tag_only_columns=True,
                    record_id_columns=MAIN.tags,
                )
            _assert_stream_and_row_fields(stream, native_async=False)


def test_a_range_restriction_does_not_depend_on_the_arrangement(
    tmp_path: Path,
) -> None:
    """``col(c).in_ranges`` (ITL-2245): the table's arrangement, the order of the rows
    and the order the ``by`` columns are named in change no row and no condition."""
    rows = [("a", 1, 1, 2), ("b", 2, 1, 1), ("a", 2, 0, 1), ("b", 1, 2, 3)]
    spellings = {
        "declared": col("t3").in_ranges(rows, by=("t1", "t2"), closed="both"),
        "rows-reversed": col("t3").in_ranges(
            list(reversed(rows)), by=("t1", "t2"), closed="both"
        ),
        "by-reversed": col("t3").in_ranges(
            [(t2, t1, low, high) for t1, t2, low, high in rows],
            by=("t2", "t1"),
            closed="both",
        ),
    }
    results: dict[str, dict[str, Any]] = {}
    for i, (order, layout) in enumerate(ARRANGEMENTS):
        raw = table(MAIN, order, layout)
        with fake_spiral_sdk.install(tmp_path / str(i)):
            external = fake_spiral_sdk.ExternalProject("project").create_table(
                "default.rows", key_schema=raw.select(MAIN.tags).schema
            )
            external.write(raw)
            external.record(raw.schema)
            for name, condition in spellings.items():
                stream = SpiralDBTableSource(
                    "project",
                    "rows",
                    tag_columns=MAIN.tag_orders()[order],
                    source_id="rows",
                    tag_only_columns=True,
                ).where(condition)
                results[f"{order}-{layout}-{name}"] = {
                    "rows": row_identity(list(stream.iter_data())),
                    "condition": stream.condition.to_config(),
                    "content_hash": stream.content_hash().to_string(),
                }
    assert_all_equal(results)
    # Of the six rows, (b, 2, 2) lies in no window of its (t1, t2).
    assert len(next(iter(results.values()))["rows"]) == 5


def test_plain_derived_source_and_rows_agree_on_data_and_token_fields() -> None:
    for order, layout in ARRANGEMENTS:
        job = PipelineJob(name="fields", database=InMemoryArrowDatabase())
        with job:
            SelectDataColumns(["d1", "d2", "d3"])(
                source(MAIN, PLAIN, order, layout), label="selected"
            )
        node = job.nodes["selected"]
        node.attach_databases(pipeline_database=job.database, cache_mode=CacheMode.LOG)
        job.run()
        _assert_stream_and_row_fields(node.stored_source(), native_async=False)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(case, id=case.label)
        for cases in OPERATOR_CASES.values()
        for case in cases
    ],
)
def test_operator_stream_and_rows_agree_on_tag_data_and_token_fields(
    case: OperatorCase,
) -> None:
    """Exercise every exported operator's native sync and async row paths."""
    for order, layout in ARRANGEMENTS:
        stream = case.build()(*case.sources(case.roles[0], order, layout))
        _assert_stream_and_row_fields(stream, native_async=True)


@pytest.mark.parametrize("role", ROLES)
def test_the_order_of_a_function_pods_inputs_changes_nothing(role: str) -> None:
    """``pod(a, b)`` joins its inputs: their order is not part of anything."""
    main, other = source(MAIN, role, 0, TAGS_FIRST), source(P, role, 0, TAGS_FIRST)
    assert_all_equal(
        {
            "(main, p)": with_async(across.pod(main, other)),
            "(p, main)": with_async(across.pod(other, main)),
        }
    )


@pytest.mark.parametrize("role", ROLES)
def test_the_order_of_tags_as_data_items_changes_nothing(role: str) -> None:
    origin = source(MAIN, role, 0, TAGS_FIRST)
    items = (("t1", "z1"), ("t2", "y2"), ("t3", "x3"))
    results = {}
    for order in itertools.permutations(items):
        derived = DerivedSource(
            origin, tags_as_data=dict(order), source_id="with_tags_as_data"
        )
        results[repr(order)] = {
            **identity(derived),
            "source_id": derived.source_id,
            "keys": derived.keys(),
        }
    assert_all_equal(results)


def test_the_order_of_tag_only_columns_changes_nothing() -> None:
    results = {}
    for order in itertools.permutations(("t1", "t3")):
        built = ArrowTableSource(
            table(MAIN, 0, TAGS_FIRST),
            tag_columns=list(MAIN.tags),
            tag_only_columns=list(order),
        )
        results[repr(order)] = {**identity(built), "source_id": built.source_id}
    assert_all_equal(results)


@pytest.mark.parametrize("role", [PLAIN, MIXED])
def test_the_order_of_a_raw_streams_data_tags_changes_nothing(role: str) -> None:
    tags = list(MAIN.tags)
    results = {
        repr(order): identity(
            ArrowTableStream(
                table(MAIN, 0, TAGS_FIRST), tag_columns=tags, data_tags=order
            )
        )
        for order in (["t1", "t3"], ["t3", "t1"])
    }
    assert_all_equal(results)


# ── presentation ────────────────────────────────────────────────────────────


def _shown(stream: Any) -> list[Any]:
    """The tags of the rows ``head(3)`` sorted by tags shows, in order."""
    stream.as_table()  # compute, so head has rows to show
    tag_keys, _ = stream.keys()
    shown = stream.head(3, columns={"sort_by_tags": True}).as_table()
    return [sorted(row.items()) for row in shown.select(list(tag_keys)).to_pylist()]


@pytest.mark.parametrize(
    "role", [pytest.param(r, marks=[xfail("ITL-1270")]) for r in ROLES]
)
def test_which_rows_head_shows_does_not_depend_on_tag_order(role: str) -> None:
    shown = {order: _shown(source(MAIN, role, order, TAGS_FIRST)) for order in range(3)}
    assert shown[0] == shown[1] == shown[2]


# ── exceptions: where order is meant to count ───────────────────────────────


def test_record_id_columns_order_counts() -> None:
    """``record_id_columns`` is the explicit key order: record ids follow it."""
    ids = set()
    for key in (["t1", "t2", "t3"], ["t3", "t2", "t1"]):
        built = _arrow_source(PLAIN, 0, TAGS_FIRST, Path(), record_id_columns=key)
        ids.add(tuple(sorted(r[2] for r in identity(built)["rows"])))
    assert len(ids) == 2


def test_the_docs_list_every_exception() -> None:
    """The section of ``docs/concepts/identity.md`` lists exactly ``ORDER_EXCEPTIONS``."""
    page = Path(orcapod.__file__).parents[2] / "docs" / "concepts" / "identity.md"
    section = page.read_text().split("## Order never counts, except where you give it")[
        1
    ]
    section = section.split("\n## ", 1)[0]
    table = section.split("| Order that counts | Why |\n|---|---|\n", 1)[1]
    listed = table.split("\n\n", 1)[0].splitlines()
    assert listed == [f"| {e.what} | {e.reason} |" for e in ORDER_EXCEPTIONS]


def _issues_on_marks() -> set[str]:
    """The issue of every expected-failure mark on a test of this module."""
    issues = set()
    for name, test in list(globals().items()):
        if not (name.startswith("test_") and callable(test)):
            continue
        for mark in getattr(test, "pytestmark", []):
            marks = [mark]
            if mark.name == "parametrize":
                # A ``pytest.param`` carries its own marks.
                marks = [
                    m for param in mark.args[1] for m in getattr(param, "marks", ())
                ]
            issues |= {
                m.kwargs["reason"].split(":", 1)[0] for m in marks if m.name == "xfail"
            }
    return issues


def test_every_known_violation_is_used() -> None:
    """``KNOWN_VIOLATIONS`` is exactly the issues the generated marks name.

    An issue left in it after its last mark is gone is stale, even if this file still
    mentions it; a mark naming an issue missing from it cannot be built.
    """
    assert _issues_on_marks() == set(KNOWN_VIOLATIONS)


# ── a job: stored tables, saved and loaded ─────────────────────────────────


class PrerequisiteFailed(Exception):
    """A failed check that comes before a comparison across arrangements.

    Async against sync, loaded against saved. It is not an ``AssertionError``, so an
    expected-failure mark, which takes ``AssertionError`` only, never hides it.
    """


_VOLATILE = {"__pod_ts", "__data_id", "executed_at", "pipeline_run_id"}
JOB_OPERATORS: dict[str, Callable[[Any, Any, Any], Any]] = {
    "join": lambda s, p, q: Join()(s, p, q, label="join"),
    "group_by": lambda s, p, q: GroupBy(["t1", "t2"])(s, label="group_by"),
    "batch": lambda s, p, q: Batch(batch_size=4)(s, label="batch"),
}
# The job comparisons: the declared tag order with the tags first, the reversed tag order
# with the tags first, and the declared order with the data first and reversed.
JOB_ARRANGEMENTS = ((0, TAGS_FIRST), (1, TAGS_FIRST), (0, DATA_FIRST_REVERSED))


def _job(
    role: str, order: int, layout: str, run_async: bool, tmp: Path, *, pod: bool
) -> dict[str, Any]:
    """A job in one arrangement: what must not depend on it.

    Args:
        role: The tag role of the sources.
        order: The tag order index.
        layout: The table layout.
        run_async: Run with ``run_async`` rather than ``run``.
        tmp: Where the job is saved.
        pod: Build only the function pod node (``True``), or only the operators and
            the side effect (``False``).

    Returns:
        Each node's hashes and rows, ``stored_source`` of a node, every stored table's rows
        (volatile columns left out) and the loaded job's node hashes. A loaded node
        whose hashes differ from the saved job's fails here, in every role (a source
        slot's content hash excepted: a loaded slot over an in-memory table is unbound).
    """
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="order", database=database)
    with job:
        main = source(MAIN, role, order, layout)
        if pod:
            combine.pod(main, label="pod")
        else:
            other_p, other_q = (
                source(P, role, order, layout),
                source(Q, role, order, layout),
            )
            for build in JOB_OPERATORS.values():
                build(main, other_p, other_q)
            SideEffectPod(notify)(
                main.select_data_columns(["d1", "d3"]), label="effect"
            )
    if not pod:
        for label in JOB_OPERATORS:
            job.nodes[label].attach_databases(
                pipeline_database=database.at("ops"), cache_mode=CacheMode.LOG
            )
    if run_async:
        asyncio.run(job.run_async())
    else:
        job.run()
    out: dict[str, Any] = {}
    for label in sorted(job.nodes):
        node = job.nodes[label]
        out[f"{label}.hashes"] = (
            node.content_hash().to_string(),
            node.pipeline_hash().to_string(),
            node.node_hash().to_string(),
        )
        out[f"{label}.rows"] = row_identity(list(node.iter_data()))
    derived = job.nodes["pod" if pod else "join"].stored_source()
    out["stored_source"] = (
        derived.content_hash().to_string(),
        derived.pipeline_hash().to_string(),
        derived.source_id,
    )
    for path in database.list_table_paths():
        stored = database.get_all_records(path)
        if stored is None:
            continue
        volatile = _VOLATILE
        if path[-1] == PIPELINE_DB_SCHEMA_VERSION:
            # The record id holds the result id, which is random (ITL-1471).
            volatile = volatile | {
                PIPELINE_RUN_ID_COL,
                PIPELINE_RECORDED_AT_COL,
                "__pipeline_record_id",
            }
        elif path[-1] == OPERATOR_DB_SCHEMA_VERSION:
            # An operator cache row is stored with its insertion time (ITL-1471).
            volatile = volatile | {OPERATOR_RECORDED_AT_COL}
        keep = [c for c in stored.column_names if c not in volatile]
        out[f"stored[{'/'.join(path)}]"] = sorted(
            _masked(sorted(row.items())) for row in stored.select(keep).to_pylist()
        )
    saved = tmp / f"job_{role}_{order}_{layout}_{run_async}_{pod}.json"
    job.save(saved)
    loaded = PipelineJob.load(saved, database=database)
    out["loaded"] = {
        label: (
            None
            if isinstance(node, SourceJobNode)
            else node.content_hash().to_string(),
            node.pipeline_hash().to_string(),
        )
        for label, node in sorted(loaded.nodes.items())
    }
    # The loaded job is the job that was saved, not only equal across arrangements:
    # every node's pipeline hash, and the content hash of every node but the source
    # slots (an in-memory table is not saved, so a loaded source slot is unbound).
    for label, node in job.nodes.items():
        content, pipeline = out["loaded"][label]
        if pipeline != out[f"{label}.hashes"][1] or (
            not isinstance(node, SourceJobNode) and content != out[f"{label}.hashes"][0]
        ):
            raise PrerequisiteFailed(
                f"loaded {label}: hashes differ from the saved job"
            )
    return out


def _jobs_by_arrangement(role: str, tmp: Path, *, pod: bool) -> dict[str, Any]:
    """``_job`` in every ``JOB_ARRANGEMENTS``; the async run must equal the sync run."""
    results = {}
    for order, layout in JOB_ARRANGEMENTS:
        sync = _job(role, order, layout, False, tmp, pod=pod)
        if _job(role, order, layout, True, tmp, pod=pod) != sync:
            raise PrerequisiteFailed(f"async differs from sync in {order}/{layout}")
        results[f"{order}/{layout}"] = sync
    return results


@pytest.mark.parametrize("role", ROLES)
def test_a_jobs_operators_and_side_effect_do_not_depend_on_the_arrangement(
    role: str, tmp_path: Path
) -> None:
    """Node hashes, stored paths and rows, stored_source and a loaded job; sync and async.

    The loaded job must have the saved job's pipeline hash at every node and content
    hash at every node but the source slots, which are left out because an in-memory
    table is not saved, so a loaded source slot has no content hash.
    """
    assert_all_equal(_jobs_by_arrangement(role, tmp_path, pod=False))


@pytest.mark.parametrize("role", ROLES)
def test_a_jobs_function_pod_does_not_depend_on_the_arrangement(
    role: str, tmp_path: Path
) -> None:
    """The function pod node, alone in its job: the same elements as above.

    Building, running, the async run and loading are checked before the comparison; the
    data-tags of a fall-through pod are a set of sorted names (ITL-1246).
    """
    results = _jobs_by_arrangement(role, tmp_path, pod=True)
    assert_all_equal(results)


def test_a_saved_job_records_the_declared_order_and_loads_the_same_hashes(
    tmp_path: Path,
) -> None:
    """The saved file keeps each source's declared ``tag_columns``: placement only.

    Each loaded job has the saved job's hashes, and the two orders have the same.
    """
    database = InMemoryArrowDatabase()
    hashes = []
    for order in (0, 1):
        job = PipelineJob(name="order", database=database)
        with job:
            combine.pod(source(MAIN, PLAIN, order, TAGS_FIRST), label="pod")
        job.run()
        original = job.nodes["pod"].content_hash()
        path = tmp_path / f"job_{order}.json"
        job.save(path)
        saved = json.loads(path.read_text())
        assert saved["bindings"]["sources"]["s"]["tag_columns"] == list(
            MAIN.tag_orders()[order]
        )
        loaded = PipelineJob.load(path, database=database)
        assert loaded.nodes["pod"].content_hash() == original
        hashes.append(original)
    assert hashes[0] == hashes[1]


@function_pod(output_keys="doubled")
def _double_reading(reading: int | None) -> int:
    """Double one reading."""
    return (reading or 0) * 2


@pytest.mark.parametrize("first_source", ["a", "step_1"])
def test_explicit_suffixes_remain_addressable_in_every_definition_order(
    first_source: str,
) -> None:
    """A generated suffix never shadows a node with its own label."""
    definitions = ((first_source, 1, "step"), ("b", 2, "step"), ("c", 3, "step_1"))
    results: dict[str, dict[str, Any]] = {}
    for order in itertools.permutations(definitions):
        job = PipelineJob(name="labels", database=InMemoryArrowDatabase())
        with job:
            for name, value, label in order:
                source = ListSource("reading", [value], source_id=name)
                _ = _double_reading.pod(source, label=label)
        summary = job.run()
        assert set(summary.nodes) == {"step_1", "step_2", "step_3"}
        assert job.nodes["step_1"].as_table()["doubled"].to_pylist() == [6]
        results["".join(name for name, _, _ in order)] = {
            "labels": list(job.nodes),
            "rows": {
                name: job.nodes[name].as_table()["doubled"].to_pylist()
                for name in summary.nodes
            },
        }
    assert_all_equal(results)


@pytest.mark.parametrize("labels", [("label_z", "label_a"), (None, "label_a")])
def test_identical_invocations_keep_the_smallest_explicit_label(
    labels: tuple[str | None, str],
) -> None:
    """Invocations deduplicate whichever label was recorded first."""
    for order in (labels, labels[::-1]):
        source = ListSource("reading", [2], source_id="readings")
        job = PipelineJob(name="labels", database=InMemoryArrowDatabase())
        with job:
            for label in order:
                _ = _double_reading.pod(source, label=label)
        assert list(job.nodes) == ["readings", "label_a"]
        assert list(job.run().nodes) == ["label_a"]


def _restricted_job_run(root: Path, names: Sequence[str]) -> None:
    """Print the node labels, summary lines and warning for one job in a child process."""
    from tests.test_databases import fake_spiral_sdk

    keys = pa.schema([pa.field("subject", pa.string())])
    with fake_spiral_sdk.install(root):
        project = fake_spiral_sdk.ExternalProject("synthetic")
        for value, name in enumerate(sorted(names)):
            # Distinct readings avoid competing for the same cache entry in async.
            rows = pa.table({"subject": ["a", "b"], "reading": [value, value + 1]})
            project.create_table(f"default.{name}", key_schema=keys).write(rows)

        bindings: dict[str, StreamProtocol] = {
            name: SpiralDBTableSource(
                "synthetic", name, source_id=name, tag_only_columns=True
            ).where(subject="a")
            for name in names
        }
        pipeline = Pipeline(name="restricted")
        with pipeline:
            for name, source in bindings.items():
                # The step labels run the opposite way to the source names.
                _ = GroupBy(["subject"])(source, label=f"group_{name[-1]}")
                if name == "alpha3":
                    _ = Batch(batch_size=2)(source, label="another_alpha")
                _ = _double_reading.pod(source, label=f"read_{name}")
        results = {}
        path = root / "job.json"
        for async_run in (False, True):
            database = InMemoryArrowDatabase()
            job = PipelineJob.from_pipeline(pipeline, database, sources=bindings)
            labels = list(job.nodes)
            summary_labels: list[str] = []
            assert labels.index("group_3") < labels.index("another_alpha")
            for load_only in (False, True):
                if load_only:
                    job = PipelineJob.load(path, database=database)
                    assert list(job.nodes) == labels
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always", RestrictedAggregationWarning)
                    summary = (
                        asyncio.run(job.run_async(load_only=load_only))
                        if async_run
                        else job.run(load_only=load_only)
                    )
                (warning,) = (
                    str(item.message)
                    for item in caught
                    if item.category is RestrictedAggregationWarning
                )
                if load_only:
                    assert list(summary.nodes) == summary_labels
                    assert all(node.reused == 1 for node in summary.nodes.values())
                else:
                    summary_labels = list(summary.nodes)
                results[f"{async_run}-{load_only}"] = {
                    "nodes": list(job.nodes),
                    "summary": str(summary),
                    "warning": warning,
                }
                if not load_only:
                    job.save(path)
                    saved = json.loads(path.read_text())
                    assert list(saved["bindings"]["sources"]) == sorted(names)
                    # Independently vary the serialized order, as in pre-fix files.
                    saved["pipeline"]["edges"].reverse()
                    saved["pipeline"]["nodes"] = dict(
                        reversed(saved["pipeline"]["nodes"].items())
                    )
                    path.write_text(json.dumps(saved))
    print(json.dumps(results))


def test_restricted_job_order_is_independent_of_hash_seed_and_definition_order(
    tmp_path: Path,
) -> None:
    """Compare the full summary and warning across processes and branch orders."""
    names = ("alpha3", "beta2", "gamma1")
    results: dict[str, dict[str, Any]] = {}
    variants = (
        (("1", names), ("42", names[::-1]))
        if is_quick()
        else [
            (seed, order) for seed in ("1", "7", "42") for order in (names, names[::-1])
        ]
    )
    for seed, order in variants:
        variant = f"{seed}-{order[0]}"
        process = subprocess.run(
            [
                sys.executable,
                "-c",
                f"from {__name__} import _restricted_job_run, Path; "
                "import sys; _restricted_job_run(Path(sys.argv[1]), sys.argv[2:])",
                str(tmp_path / variant),
                *order,
            ],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert process.returncode == 0, process.stderr
        results[variant] = json.loads(process.stdout)

    assert_all_equal(results)
    for result in next(iter(results.values())).values():
        assert result["nodes"][: len(names)] == list(names)
        restrictions = next(
            line
            for line in result["summary"].splitlines()
            if line.lstrip().startswith("restricted sources:")
        )
        entries = restrictions.lstrip().removeprefix("restricted sources: ").split("; ")
        slots = []
        for entry in entries:
            match = re.fullmatch(
                r"(?P<slot>\w+) \(spiraldb_table_v1:(?P=slot)\): where subject='a'",
                entry,
            )
            assert match is not None, entry
            slots.append(match["slot"])
        assert slots == list(names)
        assert re.findall(r"'(\w+)' feeds \w+ '(\w+)'", result["warning"]) == [
            ("alpha3", "another_alpha"),
            ("alpha3", "group_3"),
            ("beta2", "group_2"),
            ("gamma1", "group_1"),
        ]
