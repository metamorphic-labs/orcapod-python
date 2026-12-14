"""``PollingSource.where``: a restriction with exact membership semantics (ITL-2254).

The same conditions and rules as ``SpiralDBTableSource.where`` (``orcapod.types``
``Condition``: equalities, ``col(c).is_in``, ``cols(...).is_in`` tuples, ranges of
integer, timestamp and date columns), matched exactly on every polled batch before its
rows are committed. A restriction is not an operator: the restricted source has the
unrestricted one's source id, content hash, pipeline hash, schema, system tags and
record ids.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from datetime import date
from pathlib import Path
from typing import Any, ClassVar

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.contexts import get_default_context
from orcapod.core.operators.filter_mask import filter_table
from orcapod.core.sources.cached_source import CachedSource
from orcapod.core.sources.polling_source import PollingSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError, RowIdentifierError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.pipeline.job import PipelineJob
from orcapod.pipeline.serialization import config_without_run_restrictions
from orcapod.types import Condition, Cursor, PollingConfig, Schema, col, cols

# Three batches, keyed by (unit, trial); two tag columns and three data columns.
_BATCHES: list[dict[str, list[Any]]] = [
    {
        "unit": ["a", "a", "b"],
        "trial": [1, 2, 1],
        "score": [0.5, -0.0, 1.5],
        "day": [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)],
        "label": ["x", "y", "z"],
    },
    {
        "unit": ["b", "c"],
        "trial": [2, 1],
        "score": [2.5, 0.0],
        "day": [date(2026, 1, 4), date(2026, 1, 5)],
        "label": ["x", "y"],
    },
    {
        "unit": ["c", "a"],
        "trial": [2, 3],
        "score": [3.5, 4.5],
        "day": [date(2026, 1, 6), date(2026, 1, 7)],
        "label": ["z", "x"],
    },
]

_SCHEMA = pa.schema(
    [
        pa.field("unit", pa.large_string(), nullable=False),
        pa.field("trial", pa.int64(), nullable=False),
        pa.field("score", pa.float64(), nullable=False),
        pa.field("day", pa.date32(), nullable=False),
        pa.field("label", pa.large_string(), nullable=False),
    ]
)


class _Service:
    """A service list arriving in batches: one batch per fetch, then nothing new."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = _BATCHES

    def identity(self) -> str:
        return "service"

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: object) -> _Service:
        return cls()

    def schema(self) -> pa.Schema:
        return _SCHEMA

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        return (cursor.value if cursor is not None else 0) < len(self.BATCHES)

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], pa.Table]:
        index = cursor.value if cursor is not None else 0
        if index >= len(self.BATCHES):
            return Cursor(value=index), _SCHEMA.empty_table()
        return Cursor(value=index + 1), pa.Table.from_pydict(
            self.BATCHES[index], schema=_SCHEMA
        )

    async def close(self) -> None:
        pass


class _Undeclared(_Service):
    """The same service without a declared schema."""

    def schema(self) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        return None


class _RepeatsAKey(_Service):
    """The second batch repeats key (b, 1) of the first."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = [
        _BATCHES[0],
        {
            "unit": ["b"],
            "trial": [1],
            "score": [9.5],
            "day": [date(2026, 2, 1)],
            "label": ["w"],
        },
    ]


def _source(
    tag_columns: tuple[str, ...] = ("unit", "trial"),
    impl: _Service | None = None,
    **kwargs: Any,
) -> PollingSource[int]:
    return PollingSource(
        impl or _Service(),
        tag_columns=tag_columns,
        record_id_columns=("unit", "trial"),
        source_id="service",
        tag_only_columns=True,
        polling_config=PollingConfig(interval=0.01, duration=0.15),
        **kwargs,
    )


def _poll_all(source: PollingSource[int]) -> pa.Table:
    """Poll every batch synchronously (one fetch per read) and return every column."""
    for _ in range(len(source._impl.BATCHES) + 1):  # pyright: ignore[reportAttributeAccessIssue, reportPrivateUsage]
        _ = source.check_for_new_data()
    return source.as_table(all_info=True)


def _rows(table: pa.Table) -> list[dict[str, Any]]:
    """Rows in key order, every column given."""
    return sorted(table.to_pylist(), key=lambda r: (r["unit"], r["trial"]))


def _keys(table: pa.Table) -> list[tuple[object, object]]:
    return sorted(
        zip(table["unit"].to_pylist(), table["trial"].to_pylist()),
        key=lambda pair: (str(pair[0]), int(str(pair[1]))),
    )


# ---------------------------------------------------------------------------
# A restriction is not an operator
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tag_columns", [("unit", "trial"), ("trial", "unit")])
def test_restricted_source_has_the_unrestricted_identity(
    tag_columns: tuple[str, ...],
) -> None:
    source = _source(tag_columns)
    restricted = source.where(cols("unit", "trial").is_in({("a", 1), ("b", 2)}))
    assert restricted is not source
    assert restricted.source_id == source.source_id
    assert restricted.content_hash() == source.content_hash()
    assert restricted.pipeline_hash() == source.pipeline_hash()
    assert restricted.output_schema(all_info=True) == source.output_schema(
        all_info=True
    )
    assert restricted.keys(all_info=True) == source.keys(all_info=True)
    assert source.condition.is_empty
    assert not restricted.condition.is_empty
    assert restricted.row_limit is None


@pytest.mark.parametrize("tag_columns", [("unit", "trial"), ("trial", "unit")])
def test_kept_rows_are_the_unrestricted_rows_over_several_batches(
    tag_columns: tuple[str, ...],
) -> None:
    condition = cols("unit", "trial").is_in({("a", 1), ("b", 2), ("c", 2)})
    everything = _poll_all(_source(tag_columns))
    kept = _poll_all(_source(tag_columns).where(condition))
    # Every column, system tags (record ids) and source info included, is the
    # unrestricted source's row; one matching row from each batch.
    assert _rows(kept) == _rows(filter_table(everything, condition))
    assert _keys(kept) == [("a", 1), ("b", 2), ("c", 2)]


# ---------------------------------------------------------------------------
# Exact membership
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "condition",
    [
        cols("unit", "trial").is_in({("a", 1), ("b", 2)}),
        cols("trial", "unit").is_in({(2, "b"), (1, "a")}),
        cols("unit", "trial").is_in([["b", 2], ["a", 1], ["a", 1]]),
    ],
)
def test_tuple_membership_is_exact_in_every_order(condition: Condition) -> None:
    kept = _poll_all(_source().where(condition))
    # Never the cross product (a, 2) or (b, 1) that two memberships would admit.
    assert _keys(kept) == [("a", 1), ("b", 2)]


def test_tuple_membership_over_three_columns_of_tags_and_data() -> None:
    condition = cols("label", "unit", "trial").is_in(
        {("x", "a", 1), ("y", "c", 1), ("x", "c", 2)}
    )
    kept = _poll_all(_source().where(condition))
    assert _keys(kept) == [("a", 1), ("c", 1)]


@pytest.mark.parametrize(
    "arguments",
    [
        ((col("unit").is_in(["a", "c"]),), {}),
        (({"unit": ["c", "a"]},), {}),
        ((), {"unit": {"a", "c"}}),
    ],
)
def test_single_column_membership_in_every_form(
    arguments: tuple[tuple[object, ...], dict[str, object]],
) -> None:
    positional, keywords = arguments
    kept = _poll_all(_source().where(*positional, **keywords))  # pyright: ignore[reportArgumentType]
    assert _keys(kept) == [("a", 1), ("a", 2), ("a", 3), ("c", 1), ("c", 2)]


def test_equalities_and_ranges_of_several_columns() -> None:
    kept = _poll_all(
        _source().where(
            col("day") >= date(2026, 1, 2),
            col("trial").between(1, 2),
            label="x",
        )
    )
    assert _keys(kept) == [("b", 2)]


def test_a_float_value_matches_negative_zero_as_filter_does() -> None:
    kept = _poll_all(_source().where(score=0.0))
    assert _keys(kept) == [("a", 2), ("c", 1)]
    # An int is taken for a float column that holds it exactly.
    assert _keys(
        _poll_all(_source().where(cols("score", "unit").is_in({(0, "a")})))
    ) == [("a", 2)]


# ---------------------------------------------------------------------------
# Chaining and refusals
# ---------------------------------------------------------------------------


def test_chained_where_adds_conditions() -> None:
    chained = _source().where(unit=["a", "b"]).where(trial=[1, 3])
    once = _source().where(col("unit").is_in(["a", "b"]) & col("trial").is_in([1, 3]))
    assert chained.condition == once.condition
    assert _keys(_poll_all(chained)) == [("a", 1), ("a", 3), ("b", 1)]


def test_a_column_restricted_to_two_values_is_refused() -> None:
    with pytest.raises(ValueError, match="already restricted to 'a'"):
        _source().where(unit="a").where(unit="b")


@pytest.mark.parametrize(
    ("arguments", "error", "message"),
    [
        ({"score": -0.0}, TypeError, "no equality to -0.0"),
        ({"score": [1.5, float("nan")]}, TypeError, "no equality to nan"),
        ({"score": 0.1 + 0.2 - 0.2}, None, None),
        ({"missing": 1}, ValueError, "does not have"),
        ({"trial": "1"}, TypeError, "trial"),
        ({"unit": None}, ValueError, "None"),
    ],
)
def test_value_rules_are_spiraldb_where_rules(
    arguments: dict[str, object], error: type[Exception] | None, message: str | None
) -> None:
    if error is None:
        _ = _source().where(**arguments)
        return
    assert message is not None
    with pytest.raises(error, match=message):
        _source().where(**arguments)


@pytest.mark.parametrize(
    "condition",
    [
        col("score") >= 1.0,
        col("unit") != "a",
        col("unit").is_null(),
        (col("unit") == "a") | (col("trial") == 1),
    ],
)
def test_forms_a_restriction_does_not_take_are_refused(condition: Condition) -> None:
    with pytest.raises(TypeError):
        _source().where(condition)


def test_a_source_without_a_declared_schema_is_refused() -> None:
    with pytest.raises(ValueError, match="declare them in impl.schema"):
        _source(impl=_Undeclared()).where(unit="a")


def test_a_batch_repeating_a_key_is_refused_also_when_the_row_does_not_match() -> None:
    plain = _source(impl=_RepeatsAKey())
    restricted = _source(impl=_RepeatsAKey()).where(unit="a")
    for source in (plain, restricted):
        _ = source.check_for_new_data()
        with pytest.raises(RowIdentifierError, match="repeats the key"):
            _ = source.check_for_new_data()


def test_rows_polled_before_where_are_carried_over_restricted() -> None:
    source = _source()
    _ = source.check_for_new_data()
    restricted = source.where(trial=2)
    # head() reads only the rows held, never polls.
    assert restricted.head(10).total_rows == 1
    assert source.head(10).total_rows == 3
    # The copy polls on from the cursor; the original keeps every row it holds.
    assert _keys(_poll_all(restricted)) == [("a", 2), ("b", 2), ("c", 2)]
    assert source.head(10).total_rows == 3


def test_a_batch_without_matching_rows_moves_no_modified_time() -> None:
    restricted = _source().where(unit="c")
    assert not restricted.check_for_new_data()  # batch 0: no c
    assert restricted.check_for_new_data()  # batch 1: (c, 1)


# ---------------------------------------------------------------------------
# Async
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tag_columns", [("unit", "trial"), ("trial", "unit")])
def test_async_iteration_keeps_the_rows_the_sync_path_keeps(
    tag_columns: tuple[str, ...],
) -> None:
    condition = cols("trial", "unit").is_in({(1, "a"), (2, "b"), (2, "c")})

    async def collect() -> list[tuple[str, int]]:
        rows: list[tuple[str, int]] = []
        async for tag, _data in _source(tag_columns).where(condition).async_iter_data():
            rows.append((tag["unit"], tag["trial"]))  # pyright: ignore[reportArgumentType]
        return sorted(rows)

    sync = _keys(_poll_all(_source(tag_columns).where(condition)))
    assert asyncio.run(collect()) == sync == [("a", 1), ("b", 2), ("c", 2)]


@pytest.mark.parametrize("tag_columns", [("unit", "trial"), ("trial", "unit")])
def test_async_rows_of_a_restricted_source_keep_its_data_context(
    tag_columns: tuple[str, ...],
) -> None:
    # Review item on PR 768: the kept rows of a batch were rebuilt in the default
    # data context, so a source of another context yielded rows of the default one.
    custom = dataclasses.replace(get_default_context(), context_key="review:custom")
    condition = cols("trial", "unit").is_in({(1, "a"), (2, "c")})

    async def collect(source: PollingSource[int]) -> list[tuple[str, str, str]]:
        rows: list[tuple[str, str, str]] = []
        async for tag, data in source.async_iter_data():
            rows.append((str(tag["unit"]), tag.data_context_key, data.data_context_key))
        return sorted(rows)

    rows = asyncio.run(
        collect(_source(tag_columns, data_context=custom).where(condition))
    )
    assert rows == [
        ("a", "review:custom", "review:custom"),
        ("c", "review:custom", "review:custom"),
    ]


# ---------------------------------------------------------------------------
# Configs, jobs and the restriction rules
# ---------------------------------------------------------------------------


def test_config_round_trips_the_condition() -> None:
    condition = cols("unit", "trial").is_in({("a", 1), ("c", 2)}) & (
        col("day") < date(2026, 1, 7)
    )
    restricted = _source().where(condition)
    config = json.loads(json.dumps(restricted.to_config()))
    unrestricted_config = _source().to_config()
    assert "where" not in unrestricted_config
    stripped = config_without_run_restrictions(config)
    assert stripped == unrestricted_config
    assert PollingSource.from_config(stripped).condition.is_empty
    rebuilt = PollingSource.from_config(config)
    assert rebuilt.condition == restricted.condition
    assert rebuilt.content_hash() == restricted.content_hash()
    assert _keys(_poll_all(rebuilt)) == [("a", 1), ("c", 2)]


@pytest.mark.parametrize(
    "saved_where",
    [
        pytest.param({}, id="empty-mapping"),
        pytest.param([], id="empty-list"),
        pytest.param("unit = a", id="text"),
        pytest.param(None, id="null"),
    ],
)
def test_config_with_a_malformed_condition_is_refused(saved_where: object) -> None:
    # Review item on PR 768: a present but malformed `where` was read as no
    # restriction, so the loaded source read every row.
    config = json.loads(json.dumps(_source().where(unit="a").to_config()))
    config["where"] = saved_where
    with pytest.raises(ValueError, match="saved PollingSource restriction"):
        _ = PollingSource.from_config(config)


@function_pod(output_keys="doubled")
def _double(score: float) -> float:
    return score * 2


@pytest.mark.parametrize("asynchronous", [False, True])
def test_job_run_reports_the_condition_and_saves_it(
    tmp_path: Path, asynchronous: bool
) -> None:
    condition = cols("unit", "trial").is_in({("a", 3), ("b", 1)})
    restricted = _source().where(condition)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        _ = _double.pod(restricted.select_data_columns("score"), label="doubled")
    for _ in range(len(_BATCHES)):
        _ = restricted.check_for_new_data()
    summary = job.run(
        orchestrator=AsyncPipelineOrchestrator() if asynchronous else None
    )
    assert summary.conditions == {"service": restricted.condition}
    assert sorted(summary.restricted_source_ids) == ["service"]
    rows = job.nodes["doubled"].as_table().to_pylist()
    assert sorted((r["unit"], r["trial"], r["doubled"]) for r in rows) == [
        ("a", 3, 9.0),
        ("b", 1, 3.0),
    ]

    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())["bindings"]["sources"]["service"]
    assert Condition.from_config(saved["where"]) == restricted.condition
    assert PollingSource.from_config(saved).condition == restricted.condition


def test_one_source_read_with_and_without_a_restriction_is_refused() -> None:
    source = _source()
    restricted = source.where(unit="a")
    job = PipelineJob(database=InMemoryArrowDatabase())
    with pytest.raises(InconsistentSourceError), job:
        _ = source.select_data_columns("score").join(
            restricted.select_data_columns("label")
        )


def test_a_cache_over_a_restricted_polling_source_is_refused() -> None:
    with pytest.raises(ValueError, match="restrict"):
        CachedSource(
            source=_source().where(unit="a"),
            cache_database=InMemoryArrowDatabase(),
        )


def test_declared_schema_is_still_the_python_schema_of_the_columns() -> None:
    tags, data = _source().where(unit="a").output_schema()
    assert dict(tags) == {"unit": str, "trial": int}
    assert dict(data) == Schema(
        {"score": float, "day": date, "label": str}
    )  # tag_only_columns=True


# ---------------------------------------------------------------------------
# The tuple-membership mask (the kernel the source applies)
# ---------------------------------------------------------------------------


def test_tuple_mask_drops_nulls_and_never_admits_a_combination() -> None:
    table = pa.table(
        {
            "a": pa.array([1, 1, 2, 2, None, 3], type=pa.int64()),
            "b": pa.array(["x", "y", "x", "y", "x", None], type=pa.large_string()),
            "c": pa.array([0.5, -0.0, 1.5, 0.0, 0.5, 2.5], type=pa.float32()),
        }
    )
    kept = filter_table(table, cols("b", "a").is_in({("x", 1), ("y", 2), ("x", 3)}))
    assert list(zip(kept["a"].to_pylist(), kept["b"].to_pylist())) == [
        (1, "x"),
        (2, "y"),
    ]
    kept = filter_table(table, cols("c", "a").is_in({(0.0, 1), (0, 2)}))
    assert kept["a"].to_pylist() == [1, 2]


def test_tuple_mask_matches_a_python_set_over_many_tuples() -> None:
    rows = [(i % 37, f"k{i % 53}", i % 5) for i in range(2_000)]
    table = pa.table(
        {
            "a": pa.array([r[0] for r in rows], type=pa.int64()),
            "b": pa.array([r[1] for r in rows], type=pa.large_string()),
            "c": pa.array([r[2] for r in rows], type=pa.int64()),
        }
    )
    wanted = {(i % 41, f"k{i % 47}", i % 7) for i in range(0, 3_000, 7)}
    kept = filter_table(
        table, cols("c", "a", "b").is_in({(c, a, b) for a, b, c in wanted})
    )
    expected = [r for r in rows if r in wanted]
    assert (
        list(zip(kept["a"].to_pylist(), kept["b"].to_pylist(), kept["c"].to_pylist()))
        == expected
    )


# ---------------------------------------------------------------------------
# Several windows of one column (ITL-2245)
# ---------------------------------------------------------------------------

_WINDOWS = [("a", 2, 4), ("b", 1, 2), ("c", 2, 3), ("a", 1, 2)]
"""Windows of ``trial`` by ``unit``, closed="left": (a, 1), (a, 2), (a, 3), (b, 1), (c, 2)."""


@pytest.mark.parametrize("tag_columns", [("unit", "trial"), ("trial", "unit")])
@pytest.mark.parametrize("reverse", [False, True], ids=["rows", "rows-reversed"])
def test_in_ranges_is_exact_over_several_batches(
    tag_columns: tuple[str, ...], reverse: bool
) -> None:
    """Every batch is matched exactly against the windows of each unit, whatever the
    tag order or the order of the windows."""
    windows = list(reversed(_WINDOWS)) if reverse else _WINDOWS
    restricted = _source(tag_columns).where(
        col("trial").in_ranges(windows, by="unit", closed="left")
    )
    assert _keys(_poll_all(restricted)) == [
        ("a", 1),
        ("a", 2),
        ("a", 3),
        ("b", 1),
        ("c", 2),
    ]


def test_an_or_of_ranges_is_the_in_ranges_condition() -> None:
    """``where`` reads an or of ranges as ``in_ranges``: one condition, the same rows."""
    written = None
    for unit, low, high in _WINDOWS:
        window = (col("unit") == unit) & (col("trial") >= low) & (col("trial") < high)
        written = window if written is None else written | window
    assert written is not None
    by_or = _source().where(written)
    by_membership = _source().where(
        col("trial").in_ranges(_WINDOWS, by="unit", closed="left")
    )
    assert by_or.condition == by_membership.condition
    assert _rows(_poll_all(by_or)) == _rows(_poll_all(by_membership))


def test_in_ranges_on_a_date_data_column() -> None:
    """A data column of dates takes windows too (``closed="both"``)."""
    restricted = _source().where(
        col("day").in_ranges(
            [
                (date(2026, 1, 1), date(2026, 1, 2)),
                (date(2026, 1, 5), date(2026, 1, 7)),
            ],
            closed="both",
        )
    )
    assert _keys(_poll_all(restricted)) == [
        ("a", 1),
        ("a", 2),
        ("a", 3),
        ("c", 1),
        ("c", 2),
    ]


def test_in_ranges_still_records_every_polled_key() -> None:
    """Both copies of the repeated key ``(b, 1)`` lie outside the restriction: the
    repeat is still refused, so keys are tracked also for rows the source drops."""
    restricted = _source(impl=_RepeatsAKey()).where(
        col("trial").in_ranges([("a", 1, 3)], by="unit", closed="left"),
        col("trial").in_ranges([("a", 5, 6), ("a", 1, 3)], by="unit", closed="left"),
    )
    _ = restricted.check_for_new_data()
    with pytest.raises(RowIdentifierError, match="repeats the key"):
        _ = restricted.check_for_new_data()


def test_in_ranges_config_round_trip() -> None:
    """The restriction is saved and loaded with the source."""
    restricted = _source().where(
        col("trial").in_ranges(_WINDOWS, by="unit", closed="left")
    )
    loaded = PollingSource.from_config(json.loads(json.dumps(restricted.to_config())))
    assert loaded.condition == restricted.condition
