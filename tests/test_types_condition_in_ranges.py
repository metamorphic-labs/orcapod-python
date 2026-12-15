"""``col(c).in_ranges`` and the or (``|``) of ranges in a restriction (ITL-2245).

The condition alone: construction checks, merging, equality, text and config, and the
normalisation of an or of ranges by ``restriction_form``. The SpiralDB reads are in
``tests/test_core/sources/test_spiraldb_table_source_range_membership.py``.
"""

from __future__ import annotations

import datetime as dt
import json
import random
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.core.operators.filter_mask import filter_table
from orcapod.types import Condition, col, cols
from orcapod.types.condition import (
    AnyOf,
    RangeMembership,
    Term,
    check_condition,
    restriction_form,
    where_condition,
)

_DAY = dt.date(2026, 12, 14)
_AWARE = dt.datetime(2026, 12, 14, 9, tzinfo=dt.timezone.utc)
_CLOSED = ("left", "both", "right", "none")
_LOWER = {"left": ">=", "both": ">=", "right": ">", "none": ">"}
_UPPER = {"left": "<", "both": "<=", "right": "<=", "none": "<"}


def _round_trip(condition: Condition) -> Condition:
    return Condition.from_config(json.loads(json.dumps(condition.to_config())))


def _node(condition: Condition) -> RangeMembership:
    (node,) = condition.range_memberships()
    return node


def _window(column: str, low: Any, high: Any, closed: str, **fixed: Any) -> Condition:
    """One alternative of an or of ranges, written with operators."""
    ref = col(column)
    lower = ref >= low if _LOWER[closed] == ">=" else ref > low
    upper = ref < high if _UPPER[closed] == "<" else ref <= high
    condition = lower & upper
    for name, value in fixed.items():
        condition = condition & (col(name) == value)
    return condition


def _or(*alternatives: Condition) -> Condition:
    result = alternatives[0]
    for alternative in alternatives[1:]:
        result = result | alternative
    return result


# -----------------------------------------------------------------------------
# Construction checks (spec 2.2)
# -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("build", "error", "match"),
    [
        (
            lambda: col("t").in_ranges([], closed="left"),
            ValueError,
            "at least one window",
        ),
        (
            lambda: col("t").in_ranges([(0, 1)], closed="open"),  # pyright: ignore[reportArgumentType]  # the test is about it
            ValueError,
            "closed is one of",
        ),
        (
            lambda: col("t").in_ranges([(0, 1, 2)], closed="left"),
            ValueError,
            "2 values",
        ),
        (
            lambda: col("t").in_ranges([(1, 0)], closed="left"),
            ValueError,
            "low end above its high end",
        ),
        (lambda: col("t").in_ranges([(1, 1)], closed="left"), ValueError, "is empty"),
        (
            lambda: col("t").in_ranges([(0, 1), (_DAY, _DAY)], closed="both"),
            TypeError,
            "of one type",
        ),
        (
            lambda: col("t").in_ranges([(0.0, float("nan"))], closed="left"),
            ValueError,
            "NaN",
        ),
        (
            lambda: col("t").in_ranges(
                [
                    (_AWARE, _AWARE.replace(hour=10)),
                    (dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)),
                ],
                closed="left",
            ),
            TypeError,
            "aware and naive",
        ),
        (
            lambda: col("t").in_ranges([("a", "b")], closed="left"),
            TypeError,
            "int, datetime",
        ),
        (
            lambda: col("t").in_ranges([("s", 0, 1)], by="t", closed="left"),
            ValueError,
            "ranged column",
        ),
        (
            lambda: col("t").in_ranges(
                [("s", "s", 0, 1)], by=("a", "a"), closed="left"
            ),
            ValueError,
            "each column once",
        ),
        (
            lambda: col("t").in_ranges([(None, 0, 1)], by="s", closed="left"),
            ValueError,
            "None",
        ),
        (
            lambda: col("t").in_ranges([("s", 0, 1), (2, 0, 1)], by="s", closed="left"),
            TypeError,
            "of one type",
        ),
        (lambda: col("t").in_ranges(5, closed="left"), TypeError, "collection of rows"),  # pyright: ignore[reportArgumentType]  # the test is about it
    ],
    ids=[
        "empty",
        "closed",
        "width",
        "reversed",
        "empty-window",
        "mixed-bound-types",
        "nan",
        "aware-and-naive",
        "string-bounds",
        "by-names-the-column",
        "by-repeated",
        "none-by-value",
        "mixed-by-types",
        "not-rows",
    ],
)
def test_construction_refusals(build, error, match):
    with pytest.raises(error, match=match):
        build()


# -----------------------------------------------------------------------------
# Merging (spec 2.3)
# -----------------------------------------------------------------------------


class TestMerging:
    def test_overlapping_windows_merge(self):
        merged = col("t").in_ranges([(0, 10), (5, 20), (30, 40)], closed="left")
        assert merged == col("t").in_ranges([(0, 20), (30, 40)], closed="left")

    @pytest.mark.parametrize("closed", ["left", "both", "right"])
    def test_touching_windows_merge_unless_none(self, closed):
        merged = col("t").in_ranges([(0, 10), (10, 20), (30, 40)], closed=closed)
        assert merged == col("t").in_ranges([(0, 20), (30, 40)], closed=closed)

    def test_touching_windows_stay_apart_under_none(self):
        kept = col("t").in_ranges([(0, 10), (10, 20)], closed="none")
        assert _node(kept).rows == ((0, 10), (10, 20))

    def test_integers_are_not_merged_by_adjacency(self):
        kept = col("t").in_ranges([(1, 3), (4, 5)], closed="both")
        assert _node(kept).rows == ((1, 3), (4, 5))

    def test_windows_merge_per_prefix_only(self):
        condition = col("t").in_ranges(
            [("a", 0, 10), ("b", 5, 20), ("a", 10, 12)], by="s", closed="left"
        )
        assert _node(condition).rows == (("a", 0, 12), ("b", 5, 20))

    def test_one_window_is_the_plain_terms(self):
        assert col("t").in_ranges([(0, 5), (5, 9)], closed="left") == (
            (col("t") >= 0) & (col("t") < 9)
        )
        by = col("t").in_ranges([("a", 0, 5)], by="s", closed="both")
        assert by == (col("s") == "a") & (col("t") >= 0) & (col("t") <= 5)
        assert not list(by.range_memberships())


# -----------------------------------------------------------------------------
# Equality, hash, text, config (spec 2.5)
# -----------------------------------------------------------------------------


_ROWS = [("s1", 1, 0, 10), ("s2", 2, 5, 9), ("s1", 1, 20, 30), ("s2", 3, 0, 1)]


class TestEquality:
    def test_row_order_and_by_order_do_not_count(self):
        rng = random.Random(7)
        base = col("t").in_ranges(_ROWS, by=("s", "u"), closed="left")
        for _ in range(4):
            shuffled = list(_ROWS)
            rng.shuffle(shuffled)
            assert col("t").in_ranges(shuffled, by=("s", "u"), closed="left") == base
        swapped = [(u, s, low, high) for s, u, low, high in _ROWS]
        other = col("t").in_ranges(swapped, by=("u", "s"), closed="left")
        assert other == base
        assert hash(other) == hash(base)
        assert other.text() == base.text()
        assert other.canonical_text() == base.canonical_text()
        assert other.to_config() == base.to_config()

    def test_split_and_merged_spellings_are_one(self):
        split = col("t").in_ranges([(0, 5), (5, 10), (20, 30)], closed="left")
        merged = col("t").in_ranges([(20, 30), (0, 10)], closed="left")
        assert split == merged
        assert hash(split) == hash(merged)

    def test_closed_counts(self):
        rows = [(0, 5), (10, 20)]
        kinds = {col("t").in_ranges(rows, closed=c) for c in _CLOSED}
        assert len(kinds) == 4

    def test_text_short_and_summarised(self):
        assert (
            col("t").in_ranges([(1, 5), (10, 20)], closed="left").text()
            == "t in ranges [1, 5), [10, 20)"
        )
        assert col("t").in_ranges(
            [("s1", 0, 1), ("s2", 2, 3), ("s1", 5, 6)], by="s", closed="both"
        ).text() == ("t in ranges by s: 's1': [0, 1], [5, 6]; 's2': [2, 3]")
        long = col("t").in_ranges(
            [(i * 10, i * 10 + 1) for i in range(30)], closed="left"
        )
        assert long.text() == "t in ranges [0, 1), [10, 11), [20, 21), ... (30 ranges)"

    @pytest.mark.parametrize(
        "condition",
        [
            pytest.param(
                col("t").in_ranges([(0, 5), (10, 20)], closed="right"), id="int"
            ),
            pytest.param(
                col("t").in_ranges(
                    [
                        (_DAY, _DAY + dt.timedelta(days=2)),
                        (_DAY + dt.timedelta(days=5), _DAY + dt.timedelta(days=6)),
                    ],
                    closed="both",
                ),
                id="date",
            ),
            pytest.param(
                col("t").in_ranges(
                    [
                        ("a", _AWARE, _AWARE + dt.timedelta(hours=1)),
                        ("b", _AWARE, _AWARE + dt.timedelta(hours=2)),
                    ],
                    by="s",
                    closed="left",
                ),
                id="datetime-by",
            ),
            pytest.param(
                col("t").in_ranges(_ROWS, by=("u", "s"), closed="none"),
                id="two-by",
            ),
        ],
    )
    def test_config_round_trip(self, condition):
        loaded = _round_trip(condition)
        assert loaded == condition
        assert loaded.text() == condition.text()
        assert loaded.to_config() == condition.to_config()

    def test_from_config_refuses_a_malformed_node(self):
        config = col("t").in_ranges([(0, 5), (10, 20)], closed="left").to_config()
        text = json.dumps(config)
        broken = json.loads(text.replace('"closed": "left"', '"closed": "sideways"'))
        with pytest.raises((TypeError, ValueError)):
            Condition.from_config(broken)


# -----------------------------------------------------------------------------
# The or (|) spelling (spec 1.3)
# -----------------------------------------------------------------------------


class TestOrSpelling:
    @pytest.mark.parametrize("closed", _CLOSED)
    @pytest.mark.parametrize(
        "by", [(), ("s",), ("s", "u")], ids=["no-by", "one-by", "two-by"]
    )
    def test_an_or_of_ranges_is_the_membership(self, closed, by):
        rows = [("a", 1, 0, 10), ("b", 2, 20, 30), ("a", 1, 40, 50)]
        width = len(by)
        values = [(*row[:width], row[2], row[3]) for row in rows]
        alternatives = [
            _window("t", low, high, closed, **dict(zip(by, prefix, strict=True)))
            for *prefix, low, high in values
        ]
        written = where_condition(_or(*alternatives))
        expected = where_condition(col("t").in_ranges(values, by=by, closed=closed))
        assert written == expected
        assert written.text() == expected.text()
        assert written.to_config() == expected.to_config()
        # Alternatives in another order, terms within one in another order.
        reordered = [
            _window(
                "t",
                low,
                high,
                closed,
                **dict(reversed(list(zip(by, prefix, strict=True)))),
            )
            for *prefix, low, high in reversed(values)
        ]
        assert where_condition(_or(*reordered)) == expected

    def test_between_is_ge_and_le(self):
        written = where_condition(col("t").between(0, 5) | col("t").between(10, 20))
        assert written == col("t").in_ranges([(0, 5), (10, 20)], closed="both")

    @pytest.mark.parametrize("closed", ["left", "both", "right"])
    def test_touching_and_overlapping_alternatives_merge(self, closed):
        written = where_condition(
            _or(
                _window("t", 0, 10, closed),
                _window("t", 10, 20, closed),
                _window("t", 15, 25, closed),
                _window("t", 40, 50, closed),
            )
        )
        assert written == col("t").in_ranges([(0, 25), (40, 50)], closed=closed)

    def test_touching_alternatives_stay_apart_under_none(self):
        written = where_condition(
            _window("t", 0, 10, "none") | _window("t", 10, 20, "none")
        )
        assert _node(written).rows == ((0, 10), (10, 20))

    def test_repeated_and_single_windows_are_plain_terms(self):
        window = _window("t", 0, 10, "left")
        plain = (col("t") >= 0) & (col("t") < 10)
        assert where_condition(window | window) == plain
        assert where_condition(window | _window("t", 10, 20, "left")) == (
            (col("t") >= 0) & (col("t") < 20)
        )
        assert col("t").in_ranges([(0, 10)], closed="left") == plain

    def test_and_arguments_and_chaining_give_one_condition(self):
        ranges = _window("t", 0, 10, "left") | _window("t", 20, 30, "left")
        together = where_condition(ranges & (col("u") == 3))
        apart = where_condition(ranges, u=3)
        chained = where_condition(ranges).combined(where_condition(None, u=3))
        assert together == apart == chained
        assert list(together.range_memberships())
        assert Term(col("u").path, "==", 3) in set(together.root.children)

    def test_a_bare_or_outside_a_restriction_stays_an_or(self):
        ranges = _window("t", 0, 10, "left") | _window("t", 20, 30, "left")
        assert isinstance(ranges.root.children[0], AnyOf)
        assert ranges != col("t").in_ranges([(0, 10), (20, 30)], closed="left")
        assert restriction_form(ranges) == col("t").in_ranges(
            [(0, 10), (20, 30)], closed="left"
        )

    @pytest.mark.parametrize(
        ("condition", "match"),
        [
            (
                _window("t", 0, 1, "left") | _window("v", 0, 1, "left"),
                "different columns",
            ),
            ((col("t") >= 0) | _window("t", 5, 6, "left"), "only one bound"),
            (
                ((col("t") >= 0) & (col("t") >= 1) & (col("t") < 5))
                | _window("t", 5, 6, "left"),
                "two lower bounds",
            ),
            (
                _window("t", 0, 1, "left", s="a") | _window("t", 5, 6, "left", u=1),
                "different columns by equality",
            ),
            (_window("t", 0, 1, "left") | _window("t", 5, 6, "both"), "mix ends"),
            (
                (_window("t", 0, 1, "left") & col("s").is_in(["a", "b"]))
                | _window("t", 5, 6, "left"),
                "membership",
            ),
            ((col("s") == "a") | (col("s") == "b"), "is_in"),
            (
                (_window("t", 0, 1, "left") & ((col("s") == "a") | (col("s") == "b")))
                | _window("t", 5, 6, "left"),
                "another or",
            ),
            (
                (col("t") >= 5) & (col("t") < 1) | _window("t", 8, 9, "left"),
                "low end above",
            ),
            ((col("t") >= 5) & (col("t") < 5) | _window("t", 8, 9, "left"), "is empty"),
        ],
        ids=[
            "different-columns",
            "one-bound",
            "two-bounds-a-side",
            "different-equality-columns",
            "mixed-closed",
            "membership",
            "equalities-only",
            "nested-or",
            "reversed",
            "empty",
        ],
    )
    def test_refused_shapes(self, condition, match):
        with pytest.raises((TypeError, ValueError), match=match):
            where_condition(condition)


# -----------------------------------------------------------------------------
# Filter refuses the node; matching in Orcapod (PollingSource's path)
# -----------------------------------------------------------------------------


def test_filter_refuses_the_membership():
    condition = col("t").in_ranges([(0, 5), (10, 20)], closed="left")
    with pytest.raises(TypeError, match=r"in_ranges.*where\(\).*or \(\|\)"):
        check_condition(condition, pa.schema([("t", pa.int64())]))


def test_filter_still_takes_a_general_or():
    ranges = _window("t", 0, 5, "left") | _window("t", 10, 20, "left")
    check_condition(ranges, pa.schema([("t", pa.int64())]))


@pytest.mark.parametrize("closed", _CLOSED)
def test_matching_in_orcapod_follows_closed(closed):
    table = pa.table(
        {
            "s": ["a", "a", "a", "a", "b", "b", None],
            "u": pa.array([1, 1, 2, 1, 1, 1, 1], pa.int64()),
            "t": pa.array([0, 5, 5, 10, 0, None, 3], pa.int64()),
        }
    )
    condition = col("t").in_ranges(
        [("a", 1, 0, 5), ("a", 1, 10, 12), ("b", 1, -5, 0)],
        by=("u", "s")[::-1],
        closed=closed,
    )
    kept = filter_table(table, condition).to_pylist()
    low_in = closed in ("left", "both")
    high_in = closed in ("both", "right")

    def inside(row: dict[str, Any]) -> bool:
        if row["t"] is None or row["s"] is None:
            return False
        windows = {("a", 1): [(0, 5), (10, 12)], ("b", 1): [(-5, 0)]}.get(
            (row["s"], row["u"]), []
        )
        return any(
            (low < row["t"] or (low_in and low == row["t"]))
            and (row["t"] < high or (high_in and high == row["t"]))
            for low, high in windows
        )

    assert kept == [row for row in table.to_pylist() if inside(row)]


def test_tuple_membership_and_ranges_combine():
    condition = where_condition(
        cols("s", "u").is_in({("a", 1), ("b", 2)}),
        col("t").in_ranges([("a", 0, 5), ("b", 0, 5)], by="s", closed="left"),
    )
    assert list(condition.tuple_memberships())
    assert list(condition.range_memberships())


def test_filter_of_an_or_of_ranges_is_unchanged():
    """``Filter`` keeps a general or: the rows, and the hashes computed on ``main``
    before ITL-2245 (no restriction form, no node)."""
    import warnings

    from orcapod.core.operators import Filter
    from orcapod.sources import ArrowTableSource

    table = pa.table(
        {
            "s": ["a", "a", "b", "b"],
            "t": pa.array([0, 5, 1, 12], pa.int64()),
            "v": pa.array([1, 2, 3, 4], pa.int64()),
        }
    )
    source = ArrowTableSource(
        table, tag_columns=["s", "t"], source_id="win", tag_only_columns=True
    )
    condition = ((col("s") == "a") & (col("t") >= 0) & (col("t") < 3)) | (
        (col("s") == "b") & (col("t") >= 10) & (col("t") < 20)
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = Filter(condition)(source)
    assert sorted(cast("list[int]", out.as_table()["v"].to_pylist())) == [1, 4]
    assert out.content_hash().to_string() == (
        "content_hash_v1:a089c049b4df6e668d3ec2b3c6a8f2930c9dded804d3e9fd40ecbcbc3ed7f89b"
    )
    assert out.pipeline_hash().to_string() == (
        "semantic_v1:0f1189cc2faec72ed8a5cf5b8ce9403a92bf80dcac5b83fc2e210144c9044403"
    )


def test_equal_prefixes_of_two_python_types_are_refused():
    """CodeRabbit (major): ``1`` and ``1.0`` name one stored value; kept as two
    prefixes, matching could miss a row or never use the second's windows."""
    with pytest.raises(ValueError, match=r"\(1,\) and \(1\.0,\) name the same"):
        col("t").in_ranges([(1, 0, 5), (1.0, 10, 15)], by="s", closed="left")
    alone = col("t").in_ranges([(1.0, 0, 5), (1.0, 10, 15)], by="s", closed="left")
    table = pa.table({"s": [1.0, 1.0, 2.0], "t": pa.array([2, 12, 2], pa.int64())})
    assert filter_table(table, alone)["t"].to_pylist() == [2, 12]


def test_combined_keeps_a_negative_zero_or_of_ranges():
    """CodeRabbit (outside the diff): an or of ranges with ``s == -0.0`` beside the
    same or with ``0.0`` is kept, so a source's float check still sees ``-0.0``."""

    def windows(zero: float) -> Condition:
        return _window("t", 0, 1, "left", s=zero) | _window("t", 5, 6, "left", s=zero)

    combined = where_condition(windows(0.0), windows(-0.0))
    (node,) = combined.range_memberships()
    assert str(node.rows[0][0]) == "-0.0"


def test_a_repeated_empty_alternative_is_a_kept_contradiction():
    """CodeRabbit (spec, 1.3): ``|`` keeps one copy of ``w``, so ``w | w`` reaches the
    restriction as the plain range ``w`` and is kept (reading no row), while an empty
    ``w`` beside another alternative is refused as an empty window."""
    empty = (col("t") >= 5) & (col("t") < 5)
    assert where_condition(empty | empty) == empty
    with pytest.raises(ValueError, match="is empty"):
        where_condition(empty | ((col("t") >= 7) & (col("t") < 9)))
