"""
Tests for StreamBase convenience methods.

These methods wrap operators and are defined on StreamBase, so they're
available on ArrowTableStream, ArrowTableSource, and all derived streams.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import cast

import pyarrow as pa

from orcapod.core.operators import (
    DropDataColumns,
    DropNulls,
    DropTagColumns,
    Explode,
    GroupBy,
    Join,
    MapTags,
    SelectDataColumns,
    SelectTagColumns,
)
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams import ArrowTableStream
from orcapod.core.streams.base import StreamBase
from orcapod.protocols.core_protocols import StreamProtocol
from tests.test_core.operators.several_items import (
    DATA_FIRST_REVERSED,
    MAIN,
    P,
    PLAIN,
    PARALLEL_LISTS,
    Q,
    ROLES,
    TAGS_FIRST,
    Arrangement,
    Spec,
    async_rows,
    fingerprint,
    make_source,
    presentation,
    rows_fingerprint,
)
import pytest

# PolarsFilter is built here on purpose; the warning of every construction is tested in
# test_polars_filter_warning.py (ITL-1296).
pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.PolarsFilterWarning")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_stream(tag_col: str, data_cols: dict, tag_data: list) -> ArrowTableStream:
    """Build an ArrowTableStream from column specs."""
    columns = {tag_col: pa.array(tag_data, type=pa.large_string())}
    for name, values in data_cols.items():
        columns[name] = pa.array(values, type=pa.int64())
    return ArrowTableStream(pa.table(columns), tag_columns=[tag_col])


def _make_source(tag_col: str, data_cols: dict, tag_data: list) -> ArrowTableSource:
    """Build an ArrowTableSource from column specs."""
    columns = {tag_col: pa.array(tag_data, type=pa.large_string())}
    for name, values in data_cols.items():
        columns[name] = pa.array(values, type=pa.int64())
    return ArrowTableSource(
        pa.table(columns),
        tag_columns=[tag_col],
        infer_nullable=True,
        tag_only_columns=True,
    )


def _make_two_tag_stream() -> ArrowTableStream:
    """A stream with tags ``k`` and ``other`` and one data column ``a``."""
    table = pa.table(
        {
            "k": pa.array(["x", "y"], type=pa.large_string()),
            "other": pa.array(["p", "q"], type=pa.large_string()),
            "a": pa.array([1, 2], type=pa.int64()),
        }
    )
    return ArrowTableStream(table, tag_columns=["k", "other"])


# ---------------------------------------------------------------------------
# Tests: join
# ---------------------------------------------------------------------------


class TestJoinConvenience:
    def test_join_requires_another_stream(self) -> None:
        with pytest.raises(TypeError, match="at least one other stream"):
            make_source(MAIN).join()

    @pytest.mark.parametrize("label", ["joined", None])
    def test_join_rejects_positional_label(self, label: str | None) -> None:
        with pytest.raises(TypeError, match="label by keyword"):
            make_source(MAIN).join(make_source(P), label)  # pyright: ignore[reportArgumentType]  # Exercise runtime validation.

    def test_join_returns_stream(self):
        s1 = _make_stream("k", {"a": [1, 2]}, ["x", "y"])
        s2 = _make_stream("k", {"b": [10, 20]}, ["x", "y"])
        result = s1.join(s2)
        table = result.as_table()
        assert table.num_rows == 2
        assert "a" in table.column_names
        assert "b" in table.column_names

    def test_join_with_label(self):
        s1 = _make_stream("k", {"a": [1]}, ["x"])
        s2 = _make_stream("k", {"b": [10]}, ["x"])
        result = s1.join(s2, label="my_join")
        assert result.label == "my_join"
        assert result.has_assigned_label

    def test_join_on_source(self):
        src1 = _make_source("k", {"a": [1, 2]}, ["x", "y"])
        src2 = _make_source("k", {"b": [10, 20]}, ["x", "y"])
        result = src1.join(src2)
        table = result.as_table()
        assert table.num_rows == 2
        assert "a" in table.column_names
        assert "b" in table.column_names

    def test_join_values_correct(self):
        s1 = _make_stream("k", {"val": [1, 2]}, ["a", "b"])
        s2 = _make_stream("k", {"score": [10, 20]}, ["a", "b"])
        result = s1.join(s2)
        table = result.as_table()
        vals = sorted(
            zip(table.column("k").to_pylist(), table.column("val").to_pylist())
        )
        assert vals == [("a", 1), ("b", 2)]


def _assert_sync_and_async_equivalent(
    result: StreamBase, expected: StreamProtocol
) -> None:
    assert fingerprint(result) == fingerprint(expected)
    assert presentation(result) == presentation(expected)
    producer = result.producer
    assert isinstance(producer, StaticOutputOperatorPod)
    assert rows_fingerprint(
        async_rows(producer, *result.upstreams)
    ) == rows_fingerprint(list(expected.iter_data()))


@pytest.mark.parametrize("layout", [TAGS_FIRST, DATA_FIRST_REVERSED])
@pytest.mark.parametrize("role", ROLES)
def test_fluent_join_builds_one_n_ary_node(layout: str, role: str) -> None:
    def arranged(spec: Spec) -> ArrowTableSource:
        order = spec.tags if layout == TAGS_FIRST else spec.tags[::-1]
        return make_source(spec, Arrangement(order, layout, role))

    stream, left, right = map(arranged, (MAIN, P, Q))
    expected = Join()(stream, left, right)
    assert list(expected.iter_data())
    for others in ((left, right), (right, left)):
        result = stream.join(*others)
        assert isinstance(result.producer, Join)
        assert len(result.upstreams) == 3
        assert {id(upstream) for upstream in result.upstreams} == {
            id(stream),
            id(left),
            id(right),
        }
        _assert_sync_and_async_equivalent(result, expected)


# ---------------------------------------------------------------------------
# Tests: semi_join
# ---------------------------------------------------------------------------


class TestSemiJoinConvenience:
    def test_semi_join_rejects_a_third_stream(self) -> None:
        s1 = _make_stream("k", {"a": [1]}, ["x"])
        s2 = _make_stream("k", {"b": [10]}, ["x"])
        s3 = _make_stream("k", {"c": [100]}, ["x"])
        with pytest.raises(TypeError, match="positional argument"):
            s1.semi_join(s2, s3)  # pyright: ignore[reportCallIssue]  # exercise runtime binding

    def test_semi_join_filters_to_matching(self):
        s1 = _make_stream("k", {"a": [1, 2, 3]}, ["x", "y", "z"])
        s2 = _make_stream("k", {"b": [10, 20]}, ["x", "z"])
        result = s1.semi_join(s2)
        table = result.as_table()
        assert table.num_rows == 2
        assert sorted(table.column("k").to_pylist()) == ["x", "z"]

    def test_semi_join_with_label(self):
        s1 = _make_stream("k", {"a": [1]}, ["x"])
        s2 = _make_stream("k", {"b": [10]}, ["x"])
        result = s1.semi_join(s2, label="my_semi")
        assert result.label == "my_semi"
        assert result.has_assigned_label


@pytest.mark.parametrize(
    ("method_name", "operands"),
    [
        ("batch", (2,)),
        ("pick", ("a", "key")),
        ("index", ("a", 0)),
    ],
)
def test_stream_operator_options_reject_extra_positional_arguments(
    method_name: str, operands: tuple[str | int, ...]
) -> None:
    stream = _make_two_tag_stream()
    method = cast("Callable[..., object]", getattr(stream, method_name))
    with pytest.raises(TypeError, match="positional argument"):
        method(*operands, "extra_column")


@pytest.mark.parametrize("role", ROLES)
@pytest.mark.parametrize("layout", [TAGS_FIRST, DATA_FIRST_REVERSED])
@pytest.mark.parametrize(
    "method_name",
    [
        "select_tag_columns",
        "select_data_columns",
        "drop_tag_columns",
        "drop_data_columns",
        "group_by",
        "drop_nulls",
        "explode",
    ],
)
def test_fluent_column_names_match_operator_in_either_order(
    method_name: str, layout: str, role: str
) -> None:
    spec = PARALLEL_LISTS if method_name == "explode" else MAIN
    order = spec.tags if layout == TAGS_FIRST else spec.tags[::-1]
    stream = make_source(spec, Arrangement(order, layout, role))
    tag_names = ("t1", "t2")
    data_names = ("d1", "d2") if role == PLAIN else ("d1", "d2", "t1")
    cases: dict[str, tuple[tuple[str, ...], StaticOutputOperatorPod]] = {
        "select_tag_columns": (tag_names, SelectTagColumns(tag_names)),
        "select_data_columns": (data_names, SelectDataColumns(data_names)),
        "drop_tag_columns": (tag_names, DropTagColumns(tag_names)),
        "drop_data_columns": (data_names, DropDataColumns(data_names)),
        "group_by": (tag_names, GroupBy(tag_names)),
        "drop_nulls": (("d2", "t1", "t2"), DropNulls(["d2", "t1", "t2"])),
        "explode": (("d1", "d2"), Explode("d1", "d2", index_tag="member")),
    }
    names, operator = cases[method_name]
    method = cast("Callable[..., StreamBase]", getattr(stream, method_name))
    options = {"index_tag": "member"} if method_name == "explode" else {}
    expected = operator(stream)
    for operands in (names, names[::-1], (list(reversed(names)),)):
        _assert_sync_and_async_equivalent(method(*operands, **options), expected)


@pytest.mark.parametrize(
    "method_name",
    [
        "select_tag_columns",
        "select_data_columns",
        "drop_tag_columns",
        "drop_data_columns",
        "group_by",
        "drop_nulls",
        "explode",
    ],
)
def test_fluent_column_names_refuse_mixed_collections_and_empty_collections(
    method_name: str,
) -> None:
    stream = make_source(MAIN)
    method = cast("Callable[..., StreamBase]", getattr(stream, method_name))
    for operands in ((["t1"], "t2"), ("t1", ["t2"])):
        with pytest.raises(TypeError, match="column names"):
            method(*operands)
    with pytest.raises(ValueError, match="empty collection"):
        method([])
    if method_name in {
        "select_tag_columns",
        "select_data_columns",
        "drop_tag_columns",
        "drop_data_columns",
    }:
        with pytest.raises(TypeError, match="column names must be strings"):
            method("t1", False)


def test_group_by_with_label() -> None:
    stream = _make_two_tag_stream()
    result = stream.group_by("k", member_order=["other"], label="grouped")
    assert result.label == "grouped"
    assert result.as_table()["a"].to_pylist() == [[1], [2]]


def test_drop_nulls_with_label() -> None:
    stream = _make_stream("k", {"a": [1, None]}, ["x", "y"])
    result = stream.drop_nulls("a", label="non_null")
    assert result.label == "non_null"
    assert result.as_table()["a"].to_pylist() == [1]


def test_select_and_drop_role_columns_with_keyword_options() -> None:
    stream = _make_two_tag_stream()
    data_stream = _make_stream("k", {"a": [1], "b": [2]}, ["x"])

    selected_tags = stream.select_tag_columns(
        ["k", "missing"], strict=False, label="selected_tags"
    )
    selected_data = data_stream.select_data_columns(
        ["a", "missing"], strict=False, label="selected_data"
    )
    dropped_tags = stream.drop_tag_columns(
        ["other", "missing"], strict=False, label="dropped_tags"
    )
    dropped_data = data_stream.drop_data_columns(
        ["b", "missing"], strict=False, label="dropped_data"
    )

    assert selected_tags.label == "selected_tags"
    assert selected_tags.keys()[0] == ("k",)
    assert selected_data.label == "selected_data"
    assert selected_data.keys()[1] == ("a",)
    assert dropped_tags.label == "dropped_tags"
    assert dropped_tags.keys()[0] == ("k",)
    assert dropped_data.label == "dropped_data"
    assert dropped_data.keys()[1] == ("a",)


# ---------------------------------------------------------------------------
# Tests: map_tags
# ---------------------------------------------------------------------------


class TestMapTagsConvenience:
    def test_map_tags_renames(self):
        s = _make_stream("k", {"a": [1, 2]}, ["x", "y"])
        result = s.map_tags({"k": "key"})
        tag_keys, _ = result.keys()
        assert "key" in tag_keys
        assert "k" not in tag_keys

    def test_map_tags_keeps_unmapped_tags_by_default(self):
        s = _make_two_tag_stream()
        tag_keys, data_keys = s.map_tags({"k": "key"}).keys()
        assert tag_keys == ("key", "other")
        assert data_keys == ("a",)

    def test_map_tags_drop_unmapped_true_drops_other_tags(self):
        s = _make_two_tag_stream()
        tag_keys, _ = s.map_tags({"k": "key"}, drop_unmapped=True).keys()
        assert tag_keys == ("key",)

    def test_map_tags_explicit_true_is_the_pre_change_behaviour(self):
        s = _make_two_tag_stream()
        assert (
            s.map_tags({"k": "key"}, drop_unmapped=True).content_hash()
            == MapTags({"k": "key"}, drop_unmapped=True)(s).content_hash()
        )
        assert (
            s.map_tags({"k": "key"}).content_hash()
            == MapTags({"k": "key"}, drop_unmapped=False)(s).content_hash()
        )

    def test_map_tags_with_label(self):
        s = _make_stream("k", {"a": [1]}, ["x"])
        result = s.map_tags({"k": "key"}, label="rename_tag")
        assert result.label == "rename_tag"
        assert result.has_assigned_label


# ---------------------------------------------------------------------------
# Tests: map_data
# ---------------------------------------------------------------------------


class TestMapDataConvenience:
    def test_map_data_renames(self):
        s = _make_stream("k", {"a": [1, 2]}, ["x", "y"])
        result = s.map_data({"a": "alpha"})
        _, data_keys = result.keys()
        assert "alpha" in data_keys
        assert "a" not in data_keys

    def test_map_data_keeps_unmapped_data_by_default(self):
        s = _make_stream("k", {"a": [1], "b": [2]}, ["x"])
        _, data_keys = s.map_data({"a": "alpha"}).keys()
        assert data_keys == ("alpha", "b")

    def test_map_data_drop_unmapped_true_drops_other_data(self):
        s = _make_stream("k", {"a": [1], "b": [2]}, ["x"])
        _, data_keys = s.map_data({"a": "alpha"}, drop_unmapped=True).keys()
        assert data_keys == ("alpha",)

    def test_map_data_with_label(self):
        s = _make_stream("k", {"a": [1]}, ["x"])
        result = s.map_data({"a": "alpha"}, label="rename_pkt")
        assert result.label == "rename_pkt"
        assert result.has_assigned_label


# ---------------------------------------------------------------------------
# Tests: select_tag_columns / select_data_columns
# ---------------------------------------------------------------------------


class TestSelectColumnsConvenience:
    def test_select_tag_columns(self):
        table = pa.table(
            {
                "k1": pa.array(["a"], type=pa.large_string()),
                "k2": pa.array(["b"], type=pa.large_string()),
                "v": pa.array([1], type=pa.int64()),
            }
        )
        s = ArrowTableStream(table, tag_columns=["k1", "k2"])
        result = s.select_tag_columns(["k1"])
        tag_keys, _ = result.keys()
        assert tag_keys == ("k1",)

    def test_select_data_columns(self):
        table = pa.table(
            {
                "k": pa.array(["a"], type=pa.large_string()),
                "v1": pa.array([1], type=pa.int64()),
                "v2": pa.array([2], type=pa.int64()),
            }
        )
        s = ArrowTableStream(table, tag_columns=["k"])
        result = s.select_data_columns(["v1"])
        _, data_keys = result.keys()
        assert data_keys == ("v1",)

    def test_select_tag_columns_with_label(self):
        table = pa.table(
            {
                "k1": pa.array(["a"], type=pa.large_string()),
                "k2": pa.array(["b"], type=pa.large_string()),
                "v": pa.array([1], type=pa.int64()),
            }
        )
        s = ArrowTableStream(table, tag_columns=["k1", "k2"])
        result = s.select_tag_columns(["k1"], label="sel_tag")
        assert result.label == "sel_tag"
        assert result.has_assigned_label


# ---------------------------------------------------------------------------
# Tests: drop_tag_columns / drop_data_columns
# ---------------------------------------------------------------------------


class TestDropColumnsConvenience:
    def test_drop_tag_columns(self):
        table = pa.table(
            {
                "k1": pa.array(["a"], type=pa.large_string()),
                "k2": pa.array(["b"], type=pa.large_string()),
                "v": pa.array([1], type=pa.int64()),
            }
        )
        s = ArrowTableStream(table, tag_columns=["k1", "k2"])
        result = s.drop_tag_columns(["k2"])
        tag_keys, _ = result.keys()
        assert "k1" in tag_keys
        assert "k2" not in tag_keys

    def test_drop_data_columns(self):
        table = pa.table(
            {
                "k": pa.array(["a"], type=pa.large_string()),
                "v1": pa.array([1], type=pa.int64()),
                "v2": pa.array([2], type=pa.int64()),
            }
        )
        s = ArrowTableStream(table, tag_columns=["k"])
        result = s.drop_data_columns(["v2"])
        _, data_keys = result.keys()
        assert "v1" in data_keys
        assert "v2" not in data_keys


# ---------------------------------------------------------------------------
# Tests: batch
# ---------------------------------------------------------------------------


class TestBatchConvenience:
    def test_batch_groups_rows(self):
        s = _make_stream("k", {"a": [1, 2, 3, 4]}, ["w", "x", "y", "z"])
        result = s.batch(batch_size=2)
        table = result.as_table()
        # 4 rows / batch_size 2 = 2 batched rows
        assert table.num_rows == 2

    def test_batch_with_label(self):
        s = _make_stream("k", {"a": [1, 2, 3]}, ["x", "y", "z"])
        result = s.batch(2, drop_partial_batch=True, label="my_batch")
        assert result.label == "my_batch"
        assert result.has_assigned_label
        assert result.as_table().num_rows == 1


# ---------------------------------------------------------------------------
# Tests: polars_filter
# ---------------------------------------------------------------------------


class TestPolarsFilterConvenience:
    def test_polars_filter_with_constraints(self):
        s = _make_stream("k", {"a": [1, 2, 3]}, ["x", "y", "z"])
        result = s.polars_filter(k="x")
        table = result.as_table()
        assert table.num_rows == 1
        assert table.column("k").to_pylist() == ["x"]

    def test_polars_filter_with_label(self):
        s = _make_stream("k", {"a": [1]}, ["x"])
        result = s.polars_filter(k="x", label="my_filter")
        assert result.label == "my_filter"
        assert result.has_assigned_label


# ---------------------------------------------------------------------------
# Tests: chaining convenience methods
# ---------------------------------------------------------------------------


class TestChaining:
    def test_join_then_select(self):
        s1 = _make_stream("k", {"a": [1, 2]}, ["x", "y"])
        s2 = _make_stream("k", {"b": [10, 20]}, ["x", "y"])
        result = s1.join(s2).select_data_columns(["a"])
        _, data_keys = result.keys()
        assert data_keys == ("a",)
        assert result.as_table().num_rows == 2

    def test_map_then_filter(self):
        s = _make_stream("k", {"val": [1, 2, 3]}, ["a", "b", "c"])
        result = s.map_data({"val": "value"}).polars_filter(k="b")
        table = result.as_table()
        assert table.num_rows == 1
        assert "value" in table.column_names

    def test_source_join_then_map(self):
        src1 = _make_source("k", {"a": [1, 2]}, ["x", "y"])
        src2 = _make_source("k", {"b": [10, 20]}, ["x", "y"])
        result = src1.join(src2).map_data({"a": "alpha", "b": "beta"})
        _, data_keys = result.keys()
        assert "alpha" in data_keys
        assert "beta" in data_keys
