"""A bare boolean column is a condition: ``filter(col("flag"))`` and ``~col("flag")``.

``col(c)`` given where a condition is taken stands for ``col(c) == True`` and
``~col(c)`` for ``col(c) == False``: one condition each, with the identity of that
equality, so no new condition kind and no new identity form exist. A null is neither
true nor false, so a row with a null is kept by neither. A column that is not boolean
is refused when the condition meets the stream. A SpiralDB source's ``where`` sends the
two forms as the equalities they are.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, col
from orcapod.core.operators import Filter
from orcapod.core.sources import ArrowTableSource
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import InputValidationError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import SpiralDBTableSource
from orcapod.types import CacheMode, Condition
from tests.test_databases import fake_spiral_sdk

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")

# Rows: (row, session, good, flag, ok, v)
# good and flag are boolean (good a tag, flag data), each with a null.
_ROWS = [
    (1, "s1", True, True, True, 10),
    (2, "s1", False, False, True, 20),
    (3, "s2", None, None, False, 30),
    (4, "s2", True, True, None, 40),
    (5, "s3", False, False, False, 50),
]


def _table(layout: str = "tags_first") -> pa.Table:
    columns = {
        "row": pa.array([r[0] for r in _ROWS], pa.int64()),
        "session": pa.array([r[1] for r in _ROWS], pa.large_string()),
        "good": pa.array([r[2] for r in _ROWS], pa.bool_()),
        "flag": pa.array([r[3] for r in _ROWS], pa.bool_()),
        "ok": pa.array([r[4] for r in _ROWS], pa.bool_()),
        "v": pa.array([r[5] for r in _ROWS], pa.int64()),
    }
    order = list(columns)
    if layout == "data_first":
        order = ["v", "ok", "flag", "good", "session", "row"]
    return pa.table({name: columns[name] for name in order})


def _source(
    layout: str = "tags_first",
    tag_columns: tuple[str, ...] = ("row", "session", "good"),
) -> ArrowTableSource:
    return ArrowTableSource(
        _table(layout),
        tag_columns=list(tag_columns),
        tag_only_columns=True,
        source_id="flags",
    )


def _rows(stream: Any) -> list[int]:
    return sorted(row["row"] for row in stream.as_table().to_pylist())


# --- Rows: true, false, null --------------------------------------------------------


class TestRows:
    @pytest.mark.parametrize("column", ["flag", "good"], ids=["data", "tag"])
    def test_the_true_rows_and_the_false_rows(self, column):
        """``col(c)`` keeps the true rows, ``~col(c)`` the false ones; the null row
        (row 3) is kept by neither."""
        source = _source()
        assert _rows(source.filter(col(column))) == [1, 4]
        assert _rows(source.filter(~col(column))) == [2, 5]

    def test_a_data_tag_is_filtered_alike(self):
        """A boolean data-tag (tag and data at once) is named alike."""
        source = ArrowTableSource(
            _table(),
            tag_columns=["row", "session", "flag"],
            tag_only_columns=False,
            source_id="flags",
        )
        assert _rows(source.filter(col("flag"))) == [1, 4]
        assert _rows(source.filter(~col("flag"))) == [2, 5]

    @pytest.mark.parametrize("layout", ["tags_first", "data_first"])
    @pytest.mark.parametrize(
        "tag_columns",
        [("row", "session", "good"), ("good", "session", "row")],
        ids=["tags_a", "tags_b"],
    )
    def test_several_boolean_columns_combined(self, layout, tag_columns):
        """Bare columns combine with each other and with every other condition, in
        either operand order, on several tag orders and table layouts."""
        source = _source(layout, tag_columns)
        cases = [
            (col("flag") & col("ok"), [1]),
            (col("ok") & col("flag"), [1]),
            (col("flag") | ~col("ok"), [1, 3, 4, 5]),
            (~col("ok") | col("flag"), [1, 3, 4, 5]),
            (col("good") & (col("v") > 15), [4]),
            ((col("v") > 15) & col("good"), [4]),
            (~col("good") | (col("session") == "s2"), [2, 3, 4, 5]),
            ((col("session") == "s2") | ~col("good"), [2, 3, 4, 5]),
            (~col("flag") & ~col("ok"), [5]),
            (~(col("flag") | col("ok")), [5]),
        ]
        for condition, expected in cases:
            assert _rows(source.filter(condition)) == expected, condition
        # Separate arguments all hold, in any order, mixed with keywords.
        assert _rows(source.filter(col("flag"), col("ok"))) == [1]
        assert _rows(source.filter(col("ok"), col("flag"))) == [1]
        assert _rows(source.filter(~col("ok"), session="s3")) == [5]
        assert _rows(source.filter({"session": "s3"}, ~col("good"))) == [5]

    def test_a_struct_field(self):
        """``col(c).field(f)`` of a boolean field is a condition too."""
        table = pa.table(
            {
                "row": [1, 2, 3, 4],
                "info": pa.array(
                    [{"bad": True}, {"bad": False}, {"bad": None}, None],
                    pa.struct([pa.field("bad", pa.bool_())]),
                ),
            }
        )
        source = ArrowTableSource(
            table, tag_columns=["row"], tag_only_columns=True, source_id="s"
        )
        assert _rows(source.filter(col("info").field("bad"))) == [1]
        assert _rows(source.filter(~col("info").field("bad"))) == [2]


# --- Refusals ------------------------------------------------------------------------


class TestRefusals:
    @pytest.mark.parametrize(
        "condition",
        [col("v"), ~col("v"), col("session"), ~col("session")],
        ids=["int", "not int", "string tag", "not string tag"],
    )
    def test_a_column_that_is_not_boolean_is_refused(self, condition):
        """At validation (the stream's types are known then), naming the remedy."""
        with pytest.raises(InputValidationError, match="bare col"):
            _source().filter(condition)

    def test_a_struct_field_that_is_not_boolean_is_refused(self):
        table = pa.table(
            {
                "row": [1, 2],
                "info": pa.array(
                    [{"n": 1}, {"n": 2}], pa.struct([pa.field("n", pa.int64())])
                ),
            }
        )
        source = ArrowTableSource(
            table, tag_columns=["row"], tag_only_columns=True, source_id="s"
        )
        with pytest.raises(InputValidationError, match="bare col"):
            source.filter(col("info").field("n")).as_table()

    def test_no_truth_value(self):
        """``not col(c)`` and ``col(a) and col(b)`` still raise, as before."""
        with pytest.raises(TypeError):
            not col("flag")  # noqa: B015  # pyright: ignore[reportGeneralTypeIssues]  # the truth test is what is tested
        with pytest.raises(TypeError):
            col("flag") and col("ok")  # noqa: B015  # the truth test is what is tested

    def test_anything_else_is_not_combined(self):
        with pytest.raises(TypeError):
            col("flag") & True  # pyright: ignore[reportOperatorIssue, reportUnusedExpression]  # refused at run time
        with pytest.raises(TypeError):
            "x" | col("flag")  # pyright: ignore[reportOperatorIssue, reportUnusedExpression]  # refused at run time


# --- Identity ------------------------------------------------------------------------


class TestIdentity:
    def test_a_bare_column_is_the_equality_to_true(self):
        """One condition and one identity with ``== True`` and ``flag=True``."""
        source = _source()
        bare = source.filter(col("flag"))
        assert Condition.of(col("flag")) == (col("flag") == True)  # noqa: E712  # the equality is what is compared
        assert Condition.of(col("flag")) == Condition.of(flag=True)
        assert bare.content_hash() == source.filter(flag=True).content_hash()
        assert bare.pipeline_hash() == source.filter(flag=True).pipeline_hash()
        assert (
            Filter(col("flag")).identity_structure()
            == Filter(Condition.of(flag=True)).identity_structure()
        )

    def test_the_negation_is_the_equality_to_false(self):
        source = _source()
        assert (~col("flag")) == (col("flag") == False)  # noqa: E712  # the equality is what is compared
        assert source.filter(~col("flag")).content_hash() == (
            source.filter(flag=False).content_hash()
        )

    def test_the_negation_differs_from_the_plain_form(self):
        source = _source()
        plain, negated = source.filter(col("flag")), source.filter(~col("flag"))
        assert plain.content_hash() != negated.content_hash()
        assert plain.pipeline_hash() != negated.pipeline_hash()
        assert Condition.of(col("flag")) != ~col("flag")

    @pytest.mark.parametrize(
        "first, second",
        [
            (col("flag") & col("ok"), col("ok") & col("flag")),
            (col("flag") | ~col("ok"), ~col("ok") | col("flag")),
            (
                (col("v") > 15) & col("good") & ~col("ok"),
                ~col("ok") & col("good") & (col("v") > 15),
            ),
            (
                Condition.of(col("flag"), ~col("good"), session="s1"),
                Condition.of({"session": "s1"}, ~col("good"), col("flag")),
            ),
        ],
        ids=["and", "or", "three", "arguments"],
    )
    def test_the_order_written_never_counts(self, first, second):
        """Equal conditions written in different orders: equal conditions, forms,
        saved forms and hashes."""
        source = _source()
        assert first == second
        assert first.canonical_form() == second.canonical_form()
        assert first.to_config() == second.to_config()
        assert (
            source.filter(first).content_hash() == source.filter(second).content_hash()
        )
        assert (
            source.filter(first).pipeline_hash()
            == source.filter(second).pipeline_hash()
        )

    def test_the_saved_form_is_the_equality(self):
        """``to_config`` writes the equality, which reads back as the same condition."""
        assert Condition.of(col("flag")).to_config() == {"flag": True}
        assert Condition.of(~col("flag")).to_config() == {"flag": False}
        mixed = col("flag") | ~col("ok")
        assert Condition.from_config(mixed.to_config()) == mixed


# --- Execution paths and a saved job -------------------------------------------------


class TestJob:
    @pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator])
    def test_sync_and_async_keep_the_same_rows(self, tmp_path, orchestrator):
        job = PipelineJob(name="flags", database=DeltaTableDatabase(tmp_path))
        with job:
            source = _source()
            source.filter(col("flag") & ~col("ok"), label="plain_and_not")
            source.filter(~col("good") | col("ok"), label="not_or_plain")
        job.run(orchestrator=orchestrator() if orchestrator else None)
        assert _rows(job.nodes["plain_and_not"]) == []
        assert _rows(job.nodes["not_or_plain"]) == [1, 2, 5]

    def test_a_saved_job_reloads_the_same_filter(self, tmp_path: Path):
        store = tmp_path / "store"
        database = DeltaTableDatabase(store)
        job = PipelineJob(name="flags", database=database)
        condition = (col("flag") | ~col("ok")) & ~col("good")
        with job:
            _source().filter(condition, label="kept")
        job.nodes["kept"].attach_databases(
            pipeline_database=database.at("flags"), cache_mode=CacheMode.LOG
        )
        job.run()
        expected = _rows(job.nodes["kept"])
        assert expected == [5]

        path = tmp_path / "job.json"
        job.save(path)
        loaded = PipelineJob.load(path, database=DeltaTableDatabase(store))
        kept, reloaded = job.nodes["kept"], loaded.nodes["kept"]
        assert reloaded.pipeline_hash() == kept.pipeline_hash()
        assert reloaded.content_hash() == kept.content_hash()
        operator = reloaded.producer
        assert isinstance(operator, Filter)
        assert operator.condition == condition
        assert _rows(reloaded.stored_source()) == expected


# --- SpiralDB where ------------------------------------------------------------------

_PROJECT = "workshop-sample"
_KEYS = pa.schema([pa.field("unit", pa.string()), pa.field("t", pa.uint64())])


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A fake SpiralDB project holding a keyed table with two boolean columns."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 2)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table("default.marks", key_schema=_KEYS).write(
            pa.table(
                {
                    "unit": ["a", "a", "b", "b", "c"],
                    "t": pa.array([1, 2, 3, 4, 5], pa.uint64()),
                    "flag": pa.array([True, False, None, True, False]),
                    "ok": pa.array([True, True, False, None, False]),
                    "n": pa.array([1, 2, 3, 4, 5], pa.int32()),
                }
            )
        )
        fake_spiral_sdk.scan_log.clear()
        yield project
        fake_spiral_sdk.scan_log.clear()


def _marks() -> SpiralDBTableSource:
    return SpiralDBTableSource(
        _PROJECT, "marks", source_id="marks", tag_only_columns=True
    )


def _times(stream: Any) -> list[int]:
    return sorted(stream.as_table()["t"].to_pylist())


class TestSpiralDBWhere:
    def test_the_bare_column_reaches_the_scan_as_equality_to_true(self, project):
        restricted = _marks().where(col("flag"))
        assert _times(restricted) == [1, 4]
        assert repr(fake_spiral_sdk.scan_log[-1].kwargs["where"]) == "flag == True"

    def test_the_negation_reaches_the_scan_as_equality_to_false(self, project):
        restricted = _marks().where(~col("flag"))
        assert _times(restricted) == [2, 5]
        assert repr(fake_spiral_sdk.scan_log[-1].kwargs["where"]) == "flag == False"

    @pytest.mark.parametrize(
        "arguments",
        [(col("flag"), ~col("ok")), (~col("ok"), col("flag"))],
        ids=["flag_first", "ok_first"],
    )
    def test_two_boolean_columns(self, project, arguments):
        """Both hold; the null rows of either column are read by neither form."""
        assert _times(_marks().where(*arguments)) == []
        assert _times(_marks().where(col("flag"), col("ok"))) == [1]
        assert _times(_marks().where(~col("flag"), ~col("ok"))) == [5]

    def test_a_restriction_keeps_the_source_identity(self, project):
        source = _marks()
        restricted = source.where(~col("flag"))
        assert restricted.content_hash() == source.content_hash()
        assert restricted.condition == Condition.of(flag=False)

    def test_where_and_filter_read_the_same_rows(self, project):
        source = _marks()
        for condition in (col("flag"), ~col("flag")):
            assert _times(source.where(condition)) == _times(source.filter(condition))

    def test_a_column_that_is_not_boolean_is_refused(self, project):
        with pytest.raises(TypeError, match="bare col"):
            _marks().where(col("n"))

    def test_or_is_still_not_pushed_down(self, project):
        """``|`` stays refused by ``where`` (a restriction is equalities and ranges);
        filter it instead."""
        with pytest.raises(TypeError, match="where takes equalities"):
            _marks().where(col("flag") | col("ok"))
