"""SpiralDBTableSource against a live SpiralDB project (ITL-186). Opt-in.

Set ``ORCAPOD_SPIRALDB_TEST_PROJECT``, ``ORCAPOD_SPIRALDB_TEST_DATASET`` and
``ORCAPOD_SPIRALDB_TEST_TABLE`` to select a keyed table that spiral-sdk can read.
Set ``ORCAPOD_SPIRALDB_TEST_PREFIX_COLUMN``, ``ORCAPOD_SPIRALDB_TEST_TIME_COLUMN``,
and ``ORCAPOD_SPIRALDB_TEST_VALUE_COLUMN`` for a different schema. The defaults
are ``sensor_id`` (a key for the equality filter), ``timestamp`` (the time key),
and ``reading_value`` (a floating-point data column). The first row supplies
the prefix values. For full coverage, use more than 1,000 rows and at least
eight timestamps for the first key prefix. Every test is read-only.

    uv run --extra spiraldb pytest tests/test_core/sources/test_spiraldb_table_source_live.py
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob, col, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import SourceTooLargeError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import SpiralDBTableSource

_SETTINGS = (
    "ORCAPOD_SPIRALDB_TEST_PROJECT",
    "ORCAPOD_SPIRALDB_TEST_DATASET",
    "ORCAPOD_SPIRALDB_TEST_TABLE",
)
_PROJECT, _DATASET, _TABLE = (os.environ.get(name, "") for name in _SETTINGS)
_MISSING_SETTINGS = [name for name in _SETTINGS if not os.environ.get(name)]

pytestmark = pytest.mark.skipif(
    bool(_MISSING_SETTINGS),
    reason=f"Set {', '.join(_MISSING_SETTINGS)} to run the live SpiralDB source tests",
)

_PREFIX_COLUMN = os.getenv("ORCAPOD_SPIRALDB_TEST_PREFIX_COLUMN", "sensor_id")
_TIME_COLUMN = os.getenv("ORCAPOD_SPIRALDB_TEST_TIME_COLUMN", "timestamp")
_VALUE_COLUMN = os.getenv("ORCAPOD_SPIRALDB_TEST_VALUE_COLUMN", "reading_value")
_MIN_ROWS = 1_000


def _live_source(**options: Any) -> SpiralDBTableSource:
    """Build a source for the configured keyed table."""
    return SpiralDBTableSource(
        _PROJECT, _TABLE, dataset=_DATASET, tag_only_columns=True, **options
    )


def _require_a_large_table() -> SpiralDBTableSource:
    """Return the source or skip when the table has too few rows."""
    source = _live_source()
    recorded = source.row_count_estimate
    if recorded <= _MIN_ROWS:
        pytest.skip(
            f"The configured table has {recorded} rows; need more than {_MIN_ROWS}"
        )
    return source


def test_building_a_source_is_quick_and_names_the_table():
    """Building a source takes under 10 seconds and names the table and its id."""
    start = time.monotonic()
    source = _live_source()
    elapsed = time.monotonic() - start

    assert elapsed < 10
    assert source.source_id == (
        f"spiraldb_table_v1:{_PROJECT}.{_DATASET}.{_TABLE}@{source.table_id}"
    )
    assert source.table_id.startswith("table_")
    assert _PREFIX_COLUMN != _TIME_COLUMN
    assert {_PREFIX_COLUMN, _TIME_COLUMN}.issubset(source.keys()[0])
    assert source.row_count_estimate > 0


def test_limit_reads_the_first_rows():
    """``limit=1000`` reads 1,000 rows with distinct record ids."""
    _require_a_large_table()
    source = _live_source(limit=1000)

    table = source.as_table(all_info=True)

    assert table.num_rows == 1000
    (record_ids,) = [
        table.column(name)
        for name in table.column_names
        if name.startswith("_tag_record_id::")
    ]
    assert len(set(record_ids.to_pylist())) == 1000


def test_where_reads_only_matching_rows_with_the_same_record_ids():
    """``where`` reads only matching rows, each with its unfiltered record id."""
    first = _live_source(limit=1).as_table(all_info=True)
    prefix = first.column(_PREFIX_COLUMN)[0].as_py()
    source = _live_source(where={_PREFIX_COLUMN: prefix}, max_rows=None)

    table = source.as_table(all_info=True)

    assert table.num_rows > 0
    assert set(table.column(_PREFIX_COLUMN).to_pylist()) == {prefix}
    record_id = next(n for n in table.column_names if n.startswith("_tag_record_id::"))
    assert first.column(record_id)[0].as_py() in table.column(record_id).to_pylist()


def test_a_whole_table_over_the_cap_is_refused_without_reading():
    """A table over ``max_rows`` is refused within 10 seconds, without a read."""
    _require_a_large_table()
    source = _live_source(max_rows=10)

    start = time.monotonic()
    with pytest.raises(SourceTooLargeError, match="limit="):
        source.as_table()
    assert time.monotonic() - start < 10


def test_an_async_job_over_a_limited_read(tmp_path: Path):
    """An async job computes a 500-row read once; a rerun computes nothing."""
    calls: list[float | None] = []

    @function_pod(output_keys="doubled")
    def double(reading_value: float | None) -> float | None:
        """Return twice ``reading_value``, recording the call."""
        calls.append(reading_value)
        return None if reading_value is None else 2 * reading_value

    def run() -> PipelineJob:
        """Build the job over a 500-row read and run it asynchronously."""
        job = PipelineJob(name="live", database=DeltaTableDatabase(tmp_path / "store"))
        with job:
            source = _live_source(limit=500).map_data(
                {_VALUE_COLUMN: "reading_value"}, drop_unmapped=True
            )
            double.pod(source, label="double")
        job.run(orchestrator=AsyncPipelineOrchestrator())
        return job

    assert run().nodes["double"].as_table().num_rows == 500
    assert 0 < len(calls) <= 500
    calls.clear()
    run()
    assert calls == []


def test_tags_as_data_keeps_grouped_times_in_order():
    """Grouping by the non-timestamp keys orders each group's copied timestamps (ITL-996).

    The time key is the only key column outside the group key, so it alone orders the
    members of a group.
    """
    tags, data = _require_a_large_table().keys()
    existing_columns = set(tags) | set(data)
    time_copy = f"{_TIME_COLUMN}_copy"
    while time_copy in existing_columns:
        time_copy += "_"
    source = _live_source(tags_as_data={_TIME_COLUMN: time_copy}, limit=20_000)
    prefix_key = [c for c in tags if c != _TIME_COLUMN]

    # GroupBy keeps only its keys, so the original time key is dropped already (ITL-1070).
    per_prefix = source.group_by(prefix_key)

    assert time_copy in per_prefix.keys()[1]
    rows = per_prefix.as_table().to_pylist()
    sample = source.as_table()
    expected_keys = {
        tuple(row[key] for key in prefix_key)
        for row in sample.select(prefix_key).to_pylist()
    }
    assert len(rows) == len(expected_keys)
    assert sum(len(r[time_copy]) for r in rows) == sample.num_rows
    for row in rows:
        assert row[time_copy] == sorted(row[time_copy])


def _first_prefix() -> tuple[SpiralDBTableSource, list[Any]]:
    """Return a source for the first full key prefix and its sorted times."""
    first = _live_source(limit=1)
    row = first.as_table().to_pylist()[0]
    prefix_key = {c: row[c] for c in first.keys()[0] if c != _TIME_COLUMN}
    source = _live_source(max_rows=None)
    prefix = source.where(prefix_key) if prefix_key else source
    times: list[Any] = sorted(
        t for t in prefix.as_table().column(_TIME_COLUMN).to_pylist() if t is not None
    )
    if len(times) < 8:
        pytest.skip("the first key prefix holds too few rows for a window")
    return prefix, times


def test_a_window_reads_the_rows_a_local_filter_keeps():
    """A time window (with equality on the key prefix) reads exactly the rows of
    the prefix that pyarrow keeps, with their record ids, in either argument order
    (ITL-998)."""
    prefix, times = _first_prefix()
    start, stop = times[len(times) // 4], times[len(times) // 2]
    whole = prefix.as_table(all_info=True)
    kind = whole.schema.field(_TIME_COLUMN).type
    expected = whole.filter(
        pc.and_(
            pc.greater_equal(whole[_TIME_COLUMN], pa.scalar(start, kind)),
            pc.less(whole[_TIME_COLUMN], pa.scalar(stop, kind)),
        )
    )

    for bounds in (
        (col(_TIME_COLUMN) >= start, col(_TIME_COLUMN) < stop),
        (col(_TIME_COLUMN) < stop, col(_TIME_COLUMN) >= start),
    ):
        window = prefix.where(*bounds)
        assert window.as_table(all_info=True).equals(expected)
        assert window.content_hash() == prefix.content_hash()
    assert expected.num_rows > 0


def test_a_window_with_a_limit_and_head_reads_its_first_rows():
    prefix, times = _first_prefix()
    window = prefix.where(col(_TIME_COLUMN) >= times[2])

    first = window.as_table()[_TIME_COLUMN].to_pylist()
    assert first == [t for t in times if t >= times[2]]
    assert (
        prefix.where(col(_TIME_COLUMN) >= times[2])
        .head(3)
        .as_table()[_TIME_COLUMN]
        .to_pylist()
        == first[:3]
    )
    limited = _live_source(limit=2, max_rows=None).where(
        prefix.condition, col(_TIME_COLUMN) >= times[2]
    )
    assert limited.as_table()[_TIME_COLUMN].to_pylist() == first[:2]


def test_an_empty_window_reads_no_row_with_the_full_schema():
    prefix, times = _first_prefix()
    empty = prefix.where(col(_TIME_COLUMN) >= times[3], col(_TIME_COLUMN) < times[3])

    table = empty.as_table(all_info=True)
    assert table.num_rows == 0
    assert table.schema == prefix.as_table(all_info=True).schema


def test_membership_reads_the_same_rows_in_either_value_order():
    prefix, times = _first_prefix()
    members = [times[2], times[4], times[6]]
    whole = prefix.as_table(all_info=True)
    kind = whole.schema.field(_TIME_COLUMN).type
    expected = whole.filter(
        pc.is_in(whole[_TIME_COLUMN], value_set=pa.array(members, type=kind))
    )
    first, second = [
        prefix.where(col(_TIME_COLUMN).is_in(values))
        for values in (members, list(reversed(members)))
    ]

    assert expected.num_rows >= len(members)
    assert first.condition == second.condition
    assert hash(first.condition) == hash(second.condition)
    assert first.to_config()["where"] == second.to_config()["where"]
    for source in (first, second):
        assert source.as_table(all_info=True).equals(expected)
        assert source.content_hash() == prefix.content_hash()
        assert source.pipeline_hash() == prefix.pipeline_hash()
        assert source.source_id == prefix.source_id
