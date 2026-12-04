"""A cached source refuses a changed row under a record id it holds (ITL-1396).

A ``CachedSource`` keeps every row its wrapped source ever delivered. A row whose record
id (its key columns, or its position) is already in the cache with other content is
refused before anything is written; the same row delivered again writes nothing; a row
under a new record id is added. Every cached row records when the cache wrote it, in a
column no read presents and no hash covers.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import textwrap
import warnings
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import pyarrow as pa
import pytest

from orcapod.contexts import resolve_context

from orcapod import PipelineJob, function_pod
from orcapod.core.sources import cached_source
from orcapod.core.sources.cached_source import SOURCE_RECORDED_AT_COL
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
from orcapod.databases.extension_aware_database import ExtensionAwareDatabase
from orcapod.databases.sqlite_connector import SQLiteConnector
from orcapod.errors import (
    CachedSourceChangedRowError,
    CachedSourceIdMismatchError,
    InputValidationError,
    SourceCheckFailedWarning,
    UnstorableColumnError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.protocols.core_protocols import SourceProtocol
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import ArrowTableSource, CachedSource, CSVSource, DerivedSource
from orcapod.system_constants import SOURCE_DB_SCHEMA_VERSION, constants
from orcapod.types import ColumnConfig
from tests.test_core.sources.cache_versions import with_custom_provenance
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_databases.test_spiraldb_writable_mode import writable_connector

ORCHESTRATORS = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}

Row = tuple[str, int, float, int]
"""One reading: subject, session, value, count."""

ROWS: list[Row] = [("s1", 1, 1.0, 10), ("s1", 2, 2.0, 20), ("s2", 1, 3.0, 30)]


def test_cached_source_freshness_refuses_a_circular_proxy() -> None:
    """Cache reads and freshness refuse cycles and recover after rebinding."""
    # Bound the whole probe so an infinite freshness traversal fails the test.
    script = textwrap.dedent("""\
        import pyarrow as pa
        import pytest

        from orcapod.core.sources import SourceProxy
        from orcapod.databases import InMemoryArrowDatabase
        from orcapod.errors import SourceSpecMismatchError
        from orcapod.sources import ArrowTableSource

        source = ArrowTableSource(
            pa.table({"id": [1], "value": [10]}),
            source_id="input",
            record_id_columns="id",
            tag_columns="id",
            tag_only_columns=True,
        )
        for via_cache in (False, True):
            proxy = SourceProxy(
                source.source_id,
                source.content_hash().to_string(),
                source.pipeline_hash().to_string(),
                *source.output_schema(),
            )
            cache = proxy.cached(InMemoryArrowDatabase())
            proxy.bind(cache if via_cache else proxy)
            for operation in (cache.as_table, cache.check_for_new_data):
                with pytest.raises(SourceSpecMismatchError, match=r"cycle.*ITL-1559"):
                    operation()

            proxy.bind(source)
            assert cache.check_for_new_data()
            assert cache.as_table().num_rows == 1
        """)
    _ = subprocess.run([sys.executable, "-c", script], check=True, timeout=20)


# Two arrangements of one dataset: the order of the file's columns, of the declared
# tags and of the key columns.
ARRANGEMENTS: dict[str, dict[str, list[str]]] = {
    "as_declared": {
        "file": ["subject", "session", "value", "count"],
        "tags": ["subject", "session"],
        "keys": ["subject", "session"],
    },
    "rearranged": {
        "file": ["count", "session", "value", "subject"],
        "tags": ["session", "subject"],
        "keys": ["subject", "session"],
    },
}

CALLS: list[tuple[float, int]] = []


@function_pod(output_keys=("total", "double"))
def summarize(value: float, count: int) -> tuple[float, int]:
    """Return ``value + count`` and twice ``count``."""
    CALLS.append((value, count))
    return value + count, 2 * count


@pytest.fixture(autouse=True)
def _reset() -> None:
    """Clear the recorded pod calls before each test."""
    CALLS.clear()


def _write(path: Path, rows: list[Row], arrangement: str = "as_declared") -> None:
    """Write the CSV in the chosen field order and advance its modification time."""
    previous = path.stat() if path.exists() else None
    names = ARRANGEMENTS[arrangement]["file"]
    lines = [",".join(names)]
    for subject, session, value, count in rows:
        cells = {"subject": subject, "session": session, "value": value, "count": count}
        lines.append(",".join(str(cells[name]) for name in names))
    path.write_text("\n".join(lines) + "\n")
    if previous is not None:
        # CSV freshness uses mtime and size. Same-size rewrites must be observable.
        os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1_000_000_000))


def _csv(path: Path, arrangement: str = "as_declared", *, keyed: bool = True) -> Any:
    """Declare the CSV input without materializing a cache."""
    kwargs: dict[str, Any] = {}
    if keyed:
        kwargs["record_id_columns"] = ARRANGEMENTS[arrangement]["keys"]
    return CSVSource(
        str(path),
        tag_columns=ARRANGEMENTS[arrangement]["tags"],
        tag_only_columns=True,
        source_id="readings",
        **kwargs,
    )


def _cached(
    path: Path, cache: Any, arrangement: str = "as_declared", *, keyed: bool = True
) -> CachedSource:
    """Wrap the source without reading or writing the cache."""
    return CachedSource(_csv(path, arrangement, keyed=keyed), cache_database=cache)


def _job(source: Any, database: Any) -> PipelineJob:
    """Build the job without running it."""
    job = PipelineJob(name="readings_job", database=database)
    with job:
        summarize.pod(source, label="summary")
    return job


def _run(job: PipelineJob, orchestrator: str) -> Any:
    """Run the job and materialize the caches it reads."""
    return job.run(orchestrator=ORCHESTRATORS[orchestrator]())


def _presented(source: Any) -> list[Row]:
    """Read the source, materializing its cache if needed, and sort its rows."""
    return sorted(
        (r["subject"], r["session"], r["value"], r["count"])
        for r in source.as_table().to_pylist()
    )


def _stored_cache(source: CachedSource, cache: Any) -> pa.Table:
    """The cache table as the database holds it, every stored column."""
    table = cache.get_all_records(
        source.cache_path, record_id_column=CachedSource.HASH_COLUMN_NAME
    )
    assert table is not None
    return table


def _cache_rows(source: CachedSource, cache: Any) -> list[tuple[Any, ...]]:
    """Every stored cell of the cache, rows sorted: equal when nothing was written."""
    table = _stored_cache(source, cache)
    names = sorted(table.column_names)
    return sorted(tuple(row[name] for name in names) for row in table.to_pylist())


def _stored_tables(database: InMemoryArrowDatabase) -> dict[tuple[str, ...], int]:
    """Every table of a job database with its number of rows."""
    counts: dict[tuple[str, ...], int] = {}
    for path in database.list_table_paths(()):
        table = database.get_all_records(tuple(path))
        counts[tuple(path)] = 0 if table is None else table.num_rows
    return counts


def _changed(rows: list[Row], *keys: tuple[str, int]) -> list[Row]:
    """``rows`` with the value of each named key moved by a half."""
    return [
        (s, n, v + 0.5, c) if (s, n) in keys else (s, n, v, c) for s, n, v, c in rows
    ]


# ---------------------------------------------------------------------------
# A changed row under an existing key is refused
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_a_changed_value_under_an_existing_key_is_refused_in_a_new_job(
    tmp_path: Path, orchestrator: str, arrangement: str
) -> None:
    """Refuse a revised payload when a new job opens an existing keyed cache."""
    path = tmp_path / "readings.csv"
    cache, database = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    _write(path, ROWS, arrangement)
    first = _cached(path, cache, arrangement)
    _ = _run(_job(first, database), orchestrator)
    assert len(CALLS) == 3
    cache_before = _cache_rows(first, cache)
    stored_before = _stored_tables(database)
    CALLS.clear()

    _write(path, _changed(ROWS, ("s1", 2)), arrangement)
    second = _cached(path, cache, arrangement)
    with pytest.raises(CachedSourceChangedRowError) as refused:
        _ = _run(_job(second, database), orchestrator)

    message = str(refused.value)
    assert "csv_v1:readings" in message
    assert '{"subject":"s1","session":2}' in message
    assert "1 row" in message
    assert "source id" in message and "cache" in message  # the remedy
    assert isinstance(refused.value, InputValidationError)
    assert CALLS == []
    assert _cache_rows(second, cache) == cache_before
    assert _stored_tables(database) == stored_before


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_changed_value_is_refused_in_the_job_that_cached_it(
    tmp_path: Path, orchestrator: str
) -> None:
    """The file changes under a live job: its next run is refused, nothing written."""
    path = tmp_path / "readings.csv"
    cache, database = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    _write(path, ROWS)
    source = _cached(path, cache)
    job = _job(source, database)
    _ = _run(job, orchestrator)
    cache_before = _cache_rows(source, cache)
    stored_before = _stored_tables(database)
    CALLS.clear()

    _write(path, _changed(ROWS, ("s2", 1)))
    with pytest.raises(CachedSourceChangedRowError, match="csv_v1:readings"):
        _ = _run(job, orchestrator)
    assert CALLS == []
    assert _cache_rows(source, cache) == cache_before
    assert _stored_tables(database) == stored_before
    # It stays refused: a later read does not present the cache as if nothing changed.
    with pytest.raises(CachedSourceChangedRowError):
        _ = source.as_table()


def test_unchanged_cache_io_matches_main_except_conflict_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pin the database calls for each phase with unchanged source rows.

    Initial ingestion makes two full reads, two schema checks, three refreshes,
    one append, and one flush. Warm freshness and reads make zero calls. A
    reopened cache's preview and freshness check each make one projected read,
    one schema check, and one refresh. Reading the reopened cache makes one
    full read, one projected read, two schema checks, two refreshes, one
    append, and one flush. Each phase makes zero calls of any unlisted kind.
    """
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    db = InMemoryArrowDatabase()
    methods = (
        "get_all_records",
        "get_records_with_column_value",
        "get_table_schema",
        "refresh_table",
        "add_records",
        "flush",
    )
    spies = {name: Mock(wraps=getattr(db, name)) for name in methods}
    for name, spy in spies.items():
        monkeypatch.setattr(db, name, spy)

    def assert_calls(
        *,
        full: int = 0,
        projected: int = 0,
        schema: int = 0,
        refresh: int = 0,
        writes: int = 0,
    ) -> None:
        """Assert one phase's exact I/O counts and reset every spy for the next.

        Args:
            full: Expected full reads.
            projected: Expected projected reads.
            schema: Expected schema checks.
            refresh: Expected table refreshes.
            writes: Expected calls each to `add_records` and `flush`.
        """
        assert tuple(spies[name].call_count for name in methods) == (
            full,
            projected,
            schema,
            refresh,
            writes,
            writes,
        )
        for spy in spies.values():
            spy.reset_mock()

    source = _cached(path, db)
    assert _presented(source) == ROWS
    # Main makes the same full reads and writes. Validation also checks schema
    # and refreshes the handle, including before the first append.
    assert_calls(full=2, schema=2, refresh=3, writes=1)
    assert not source.check_for_new_data()
    assert_calls()
    assert _presented(source) == ROWS
    assert_calls()

    reopened = _cached(path, db)
    assert reopened.head().table.num_rows == 0
    # Main's preview skips storage. The projection checks for stored conflicts.
    assert_calls(projected=1, schema=1, refresh=1)
    assert not reopened.check_for_new_data()
    # Conflict validation is projected here. Main makes one full read.
    assert_calls(projected=1, schema=1, refresh=1)
    assert _presented(reopened) == ROWS
    # Main makes the same write and full readback. Validate before the append.
    assert_calls(full=1, projected=1, schema=2, refresh=2, writes=1)


def test_warm_refusal_preserves_the_held_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that refusing changed rows preserves the same held stream object.

    The refusal happens before any append or flush. It preserves the source
    bindings and freshness timestamps, and leaves the stored rows and metadata
    intact.
    """
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    db = InMemoryArrowDatabase()
    source = _csv(path).cached(db, cache_path=("warm",))
    assert _presented(source) == ROWS
    before = _stored_cache(source, db)
    stream = source._cached_stream
    bindings = source._source_bindings
    modified = source.last_modified
    seen = source._source_seen
    assert stream is not None

    _write(path, _changed(ROWS, ("s1", 2)))

    def unexpected_write(*args: object, **kwargs: object) -> None:
        pytest.fail("A changed-row refusal must occur before add_records or flush")

    monkeypatch.setattr(type(db), "add_records", unexpected_write)
    monkeypatch.setattr(type(db), "flush", unexpected_write)
    for check in (
        source.check_for_new_data,
        source.check_for_new_data,
        source.as_table,
    ):
        with pytest.raises(CachedSourceChangedRowError, match='"session":2'):
            _ = check()

        assert _stored_cache(source, db).equals(before, check_metadata=True)
        assert source._source_bindings is bindings
        assert source.last_modified == modified
        assert source._source_seen == seen
        assert source._cached_stream is stream

    new: Row = ("s2", 2, 4.0, 40)
    _write(path, [*ROWS, new])
    assert source.check_for_new_data()
    assert not source.check_for_new_data()
    assert source._cached_stream is None
    assert _stored_cache(source, db).equals(before, check_metadata=True)


def test_writable_cache_freshness_refuses_a_mixed_delivery(tmp_path: Path) -> None:
    """Reject an edit with an append before a job computes or writes either row."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    with fake.install(tmp_path):
        cache = ConnectorArrowDatabase(writable_connector(held=False))
        source = _cached(path, cache)
        results = InMemoryArrowDatabase()
        job = _job(source, results)
        _ = asyncio.run(job.run_async())
        before = _stored_cache(source, cache)
        stored_before = _stored_tables(results)
        held = source._cached_stream
        seen = source._source_seen
        modified = source.last_modified
        assert held is not None
        CALLS.clear()

        new: Row = ("s3", 1, 5.0, 50)
        _write(path, [*_changed(ROWS, ("s1", 2)), new])
        for check in (source.check_for_new_data, lambda: asyncio.run(job.run_async())):
            with pytest.raises(CachedSourceChangedRowError, match='"session":2'):
                _ = check()
            assert source._cached_stream is held
            assert source._source_seen == seen
            assert source.last_modified == modified
            assert _stored_cache(source, cache).equals(before, check_metadata=True)
            assert _stored_tables(results) == stored_before
            assert CALLS == []

        _write(path, [*ROWS, new])
        assert source.check_for_new_data()
        assert _stored_cache(source, cache).equals(before, check_metadata=True)
        _ = asyncio.run(job.run_async())
        assert _presented(source) == sorted([*ROWS, new])
        assert CALLS == [(5.0, 50)]


@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_several_changed_keys_are_named_up_to_five_with_their_count(
    tmp_path: Path, arrangement: str
) -> None:
    """Report the total conflict count and name the first five IDs in order."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    rows: list[Row] = [(f"s{i}", i, float(i), i) for i in range(8)]
    _write(path, rows, arrangement)
    first = _cached(path, cache, arrangement)
    assert len(_presented(first)) == 8
    before = _cache_rows(first, cache)

    changed_keys = [(f"s{i}", i) for i in range(7)]
    _write(path, _changed(rows, *changed_keys), arrangement)
    second = _cached(path, cache, arrangement)
    with pytest.raises(CachedSourceChangedRowError) as refused:
        _ = second.as_table()
    message = str(refused.value)
    assert "7 rows" in message
    named = [
        key
        for key in changed_keys
        if f'{{"subject":"{key[0]}","session":{key[1]}}}' in message
    ]
    assert named == changed_keys[:5]  # the first five, in record-id order
    assert _cache_rows(second, cache) == before


@pytest.mark.parametrize(
    ("column", "tag_only_columns"),
    [("site", True), ("count", True), ("site", False)],
    ids=["plain-tag", "data", "data-tag"],
)
def test_a_changed_non_key_cell_is_a_changed_row(
    column: str, tag_only_columns: bool
) -> None:
    """Changing a non-key tag, data cell or data-tag is refused before writing."""
    cache = InMemoryArrowDatabase()

    def cached(site: str, count: int) -> CachedSource:
        """Build a delivery with the same generated record key."""
        return ArrowTableSource(
            pa.table({"id": [1], "site": [site], "value": [2.0], "count": [count]}),
            record_id_columns="id",
            tag_columns="site",
            tag_only_columns=tag_only_columns,
            source_id="readings",
        ).cached(cache)

    first = cached("west", 20)
    assert first.as_table().num_rows == 1
    tags, data = first.keys()
    assert "site" in tags
    assert ("site" in data) is not tag_only_columns
    before = _stored_cache(first, cache)
    changed = cached("east", 20) if column == "site" else cached("west", 21)
    with pytest.raises(CachedSourceChangedRowError):
        _ = changed.as_table()
    assert _stored_cache(first, cache).equals(before)


@pytest.mark.parametrize("explicit_path", [False, True], ids=["automatic", "explicit"])
def test_changed_delivery_recommends_a_new_source_id_only_for_automatic_paths(
    explicit_path: bool,
) -> None:
    """Changing the source ID selects fresh storage only for automatic paths."""
    database = InMemoryArrowDatabase()
    path = ("explicit",) if explicit_path else None

    def cache(
        name: str, value: int, cache_path: tuple[str, ...] | None
    ) -> CachedSource:
        """Declare a delivery under the selected source ID and cache path."""
        return ArrowTableSource(
            pa.table({"id": [1], "value": [value]}),
            record_id_columns="id",
            source_id=name,
        ).cached(database, cache_path=cache_path)

    _ = cache("readings", 10, path).as_table()
    with pytest.raises(
        CachedSourceChangedRowError, match="Use a new cache path"
    ) as exc:
        _ = cache("readings", 20, path).as_table()
    assert ("new source id" in str(exc.value)) == (not explicit_path)

    if explicit_path:
        with pytest.raises(CachedSourceIdMismatchError):
            _ = cache("changed", 20, path).as_table()
    assert cache("changed", 20, ("fresh",) if explicit_path else path).as_table()[
        "value"
    ].to_pylist() == [20]


class _CacheClock:
    """A controllable UTC clock for cached-source writes."""

    early = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    later = datetime(2026, 1, 2, 12, tzinfo=timezone.utc)
    instant = early

    @classmethod
    def now(cls, tz: timezone) -> datetime:
        """Return the current test instant in the requested timezone."""
        return cls.instant.astimezone(tz)


@pytest.fixture
def cache_clock(monkeypatch: pytest.MonkeyPatch) -> type[_CacheClock]:
    """Replace only the cached-source write clock for this test."""
    monkeypatch.setattr(_CacheClock, "instant", _CacheClock.early)
    monkeypatch.setattr(cached_source, "datetime", _CacheClock)
    return _CacheClock


# ---------------------------------------------------------------------------
# What stays accepted
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_the_same_rows_delivered_again_write_nothing(
    tmp_path: Path, orchestrator: str, arrangement: str, cache_clock: type[_CacheClock]
) -> None:
    """Reuse cached results when the same keyed rows are delivered again."""
    path = tmp_path / "readings.csv"
    cache, database = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    _write(path, ROWS, arrangement)
    first = _cached(path, cache, arrangement)
    _ = _run(_job(first, database), orchestrator)
    before = _cache_rows(first, cache)  # every cell, the write times included
    CALLS.clear()

    cache_clock.instant = cache_clock.later
    _write(path, list(reversed(ROWS)), arrangement)  # keyed: order is not content
    second = _cached(path, cache, arrangement)
    _ = _run(_job(second, database), orchestrator)
    assert CALLS == []
    assert _cache_rows(second, cache) == before
    assert _presented(second) == sorted(ROWS)


def test_plain_derived_source_redelivery_writes_nothing(tmp_path: Path) -> None:
    """Keep the cache and pod calls unchanged on plain derived-source redelivery."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    job = _job(_csv(path), InMemoryArrowDatabase())
    _ = job.run()
    cache = InMemoryArrowDatabase()

    first = CachedSource(DerivedSource(job.nodes["summary"]), cache)
    presented = first.as_table(all_info=True)
    assert presented.num_rows == len(ROWS)
    (record_column,) = (
        name
        for name in presented.column_names
        if name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX)
    )
    assert all(
        isinstance(record, str) and record.startswith("derived_row_v1:")
        for record in presented[record_column].to_pylist()
    )
    before = _cache_rows(first, cache)

    second = CachedSource(DerivedSource(job.nodes["summary"]), cache)
    assert second.as_table(all_info=True).equals(presented)
    assert _cache_rows(second, cache) == before


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_a_row_under_a_new_key_is_added(
    tmp_path: Path, orchestrator: str, arrangement: str
) -> None:
    """Compute and cache a row whose key has never been delivered."""
    path = tmp_path / "readings.csv"
    cache, database = InMemoryArrowDatabase(), InMemoryArrowDatabase()
    _write(path, ROWS, arrangement)
    _ = _run(_job(_cached(path, cache, arrangement), database), orchestrator)
    CALLS.clear()

    new: Row = ("s2", 2, 4.0, 40)
    _write(path, [new, *ROWS], arrangement)
    second = _cached(path, cache, arrangement)
    _ = _run(_job(second, database), orchestrator)
    assert CALLS == [(4.0, 40)]
    assert _presented(second) == sorted([*ROWS, new])
    assert _stored_cache(second, cache).num_rows == 4


def test_a_row_removed_from_the_source_stays_and_may_come_back(tmp_path: Path) -> None:
    """Retain a missing key and deduplicate its identical reappearance."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    _write(path, ROWS)
    assert _presented(_cached(path, cache)) == sorted(ROWS)
    _write(path, ROWS[:2])
    assert _presented(_cached(path, cache)) == sorted(ROWS)  # cumulative
    _write(path, ROWS)
    assert _presented(_cached(path, cache)) == sorted(ROWS)
    # A removed key that comes back with other content is a changed row.
    _write(path, ROWS[:2])
    assert _presented(_cached(path, cache)) == sorted(ROWS)
    _write(path, _changed(ROWS, ("s2", 1)))
    with pytest.raises(CachedSourceChangedRowError, match='"subject":"s2"'):
        _ = _cached(path, cache).as_table()


# ---------------------------------------------------------------------------
# Another store, another session, a reloaded job
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_a_cache_kept_on_disk_refuses_in_a_later_session(
    tmp_path: Path, orchestrator: str
) -> None:
    """New database, source and job objects over one stored cache, as a new process."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)

    def session() -> tuple[CachedSource, DeltaTableDatabase, PipelineJob]:
        """Open new source, database and job objects over the same storage."""
        cache = DeltaTableDatabase(str(tmp_path / "cache"))
        source = _cached(path, cache)
        job = _job(source, DeltaTableDatabase(str(tmp_path / "store")))
        return source, cache, job

    source, cache, job = session()
    _ = _run(job, orchestrator)
    before = _cache_rows(source, cache)
    CALLS.clear()

    source, cache, job = session()
    _ = _run(job, orchestrator)  # the same rows: accepted
    assert CALLS == []
    assert _cache_rows(source, cache) == before

    _write(path, _changed(ROWS, ("s1", 1), ("s1", 2)))
    source, cache, job = session()
    with pytest.raises(CachedSourceChangedRowError, match="2 rows"):
        _ = _run(job, orchestrator)
    assert CALLS == []
    source, cache, _ = session()
    assert _cache_rows(source, cache) == before


def test_a_reloaded_job_refuses_a_changed_row(tmp_path: Path) -> None:
    """Apply the changed-row rule after restoring a job from its definition."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    cache = DeltaTableDatabase(str(tmp_path / "cache"))
    database = DeltaTableDatabase(str(tmp_path / "store"))
    source = _cached(path, cache)
    job = _job(source, database)
    _ = job.run()
    before = _cache_rows(source, cache)
    job.save(str(tmp_path / "job.json"))
    CALLS.clear()

    _write(path, _changed(ROWS, ("s1", 2)))
    loaded = PipelineJob.load(str(tmp_path / "job.json"))
    with pytest.raises(CachedSourceChangedRowError, match='"session":2'):
        _ = loaded.run(load_only=True)
    assert CALLS == []
    assert _cache_rows(_cached(path, cache), cache) == before


@pytest.mark.parametrize("warm_table", [True, False], ids=["present", "absent"])
def test_a_delta_writer_checks_a_delivery_against_the_latest_snapshot(
    tmp_path: Path, warm_table: bool
) -> None:
    """Refuse a changed row using the latest Delta snapshot across handles."""
    path = tmp_path / "readings.csv"
    cache_dir = str(tmp_path / "cache")
    first_db = DeltaTableDatabase(cache_dir)
    _write(path, ROWS[:1])
    first = _cached(path, first_db)
    if warm_table:
        assert _presented(first) == ROWS[:1]
    else:
        assert first.get_all_records() is None

    _write(path, ROWS[:2])
    second_db = DeltaTableDatabase(cache_dir)
    second = _cached(path, second_db)
    assert _presented(second) == ROWS[:2]
    before = _cache_rows(second, second_db)

    _write(path, _changed(ROWS[:2], ("s1", 2)))
    delivery = _cached(path, first_db)
    with pytest.raises(CachedSourceChangedRowError, match='"session":2'):
        _ = delivery.as_table()
    fresh_db = DeltaTableDatabase(cache_dir)
    assert _cache_rows(delivery, fresh_db) == before


# ---------------------------------------------------------------------------
# Record ids by position: one rule for every source
# ---------------------------------------------------------------------------


def test_a_positional_source_refuses_a_changed_row_at_a_position(
    tmp_path: Path,
) -> None:
    """Refuse changed content at a cached positional record ID."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    _write(path, ROWS)
    first = _cached(path, cache, keyed=False)
    assert _presented(first) == sorted(ROWS)
    before = _cache_rows(first, cache)

    _write(path, _changed(ROWS, ("s1", 2)))
    second = _cached(path, cache, keyed=False)
    with pytest.raises(CachedSourceChangedRowError) as refused:
        _ = second.as_table()
    assert "row_1" in str(refused.value)
    assert _cache_rows(second, cache) == before


def test_a_positional_source_accepts_an_append_and_refuses_a_reorder(
    tmp_path: Path,
) -> None:
    """Accept a new position and refuse reordering that changes cached positions."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    _write(path, ROWS)
    assert _presented(_cached(path, cache, keyed=False)) == sorted(ROWS)

    new: Row = ("s2", 2, 4.0, 40)
    _write(path, [*ROWS, new])
    appended = _cached(path, cache, keyed=False)
    assert _presented(appended) == sorted([*ROWS, new])
    before = _cache_rows(appended, cache)

    # A reorder, and an insert in the middle, give positions other rows.
    for rows in (
        [ROWS[1], ROWS[0], ROWS[2], new],
        [ROWS[0], ("s9", 9, 9.0, 9), *ROWS[1:]],
    ):
        _write(path, rows)
        moved = _cached(path, cache, keyed=False)
        with pytest.raises(CachedSourceChangedRowError, match="row_"):
            _ = moved.as_table()
        assert _cache_rows(moved, cache) == before


def test_an_in_memory_source_is_held_to_the_same_rule() -> None:
    """Not a CSV matter: any wrapped source kind, here an Arrow table with keys."""

    def source(value: float) -> ArrowTableSource:
        """Build two keyed Arrow rows with a configurable second payload."""
        return ArrowTableSource(
            pa.table(
                {
                    "subject": pa.array(["s1", "s1"], pa.large_string()),
                    "session": pa.array([1, 2], pa.int64()),
                    "value": pa.array([1.0, value], pa.float64()),
                    "count": pa.array([10, 20], pa.int64()),
                }
            ),
            tag_columns=["subject", "session"],
            record_id_columns=["session", "subject"],
            tag_only_columns=True,
            source_id="readings",
        )

    cache = InMemoryArrowDatabase()
    assert CachedSource(source(2.0), cache_database=cache).as_table().num_rows == 2
    assert CachedSource(source(2.0), cache_database=cache).as_table().num_rows == 2
    with pytest.raises(
        CachedSourceChangedRowError, match="arrow_table_v1:readings"
    ) as refused:
        _ = CachedSource(source(2.5), cache_database=cache).as_table()
    assert '{"session":2,"subject":"s1"}' in str(refused.value)


@pytest.mark.parametrize("extension_aware", [False, True], ids=["raw", "extension"])
@pytest.mark.parametrize("committed", [False, True], ids=["queued", "committed"])
def test_memory_refusal_does_not_append_or_flush(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    extension_aware: bool,
    committed: bool,
) -> None:
    """Mixed changed and new keys leave existing cache rows and their queue intact."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS[:2])
    seed_db = InMemoryArrowDatabase()
    seed = _cached(path, seed_db)
    assert _presented(seed) == ROWS[:2]
    original = _stored_cache(seed, seed_db)

    memory = InMemoryArrowDatabase()
    converter = resolve_context(None).type_converter
    assert isinstance(converter, UniversalTypeConverter)
    database: ArrowDatabaseProtocol = (
        ExtensionAwareDatabase(memory, converter) if extension_aware else memory
    )
    database.add_records(
        seed.cache_path,
        original,
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        flush=committed,
    )
    _write(path, _changed(ROWS, ("s1", 1)))
    refusing = _cached(path, database.at())
    assert refusing.cache_path == seed.cache_path

    def unexpected_write(*args: object, **kwargs: object) -> None:
        pytest.fail("A changed-row refusal must occur before add_records or flush")

    with monkeypatch.context() as patch:
        patch.setattr(type(memory), "add_records", unexpected_write)
        patch.setattr(type(memory), "flush", unexpected_write)
        with pytest.raises(CachedSourceChangedRowError, match='"session":1'):
            _ = refusing.as_table()

    after = _stored_cache(refusing, database.at())
    assert after.num_rows == original.num_rows
    assert after.equals(original, check_metadata=True)
    database.flush()
    assert _stored_cache(refusing, database.at()).equals(original, check_metadata=True)


class _ReorderedReadDatabase(InMemoryArrowDatabase):
    """Return the same stored columns in a different order."""

    def get_all_records(
        self, record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        """Return a readback with its fields in reverse order."""
        records = super().get_all_records(record_path, record_id_column)
        if records is None:
            return None
        return records.select(sorted(records.column_names))


class _ReorderedDeliverySource(ArrowTableSource):
    """Return the same delivered columns in a different order."""

    def as_table(self, **kwargs: Any) -> pa.Table:
        """Present the delivery with its fields in reverse order."""
        table = super().as_table(**kwargs)
        return table.select(sorted(table.column_names))


@pytest.mark.parametrize("custom_tags", [False, True], ids=["generated", "custom"])
def test_a_clean_cache_accepts_a_sorted_first_delivery(custom_tags: bool) -> None:
    """An adapter reordering a delivery still identifies the generated record ID."""
    table = pa.table({"id": [1, 2], "value": [10, 20]})
    source = _ReorderedDeliverySource(
        table,
        record_id_columns="id",
        source_id="sorted_readings",
    )
    if custom_tags:
        with_custom_provenance(
            source,
            {"record_id::custom": "constant", "source_id::custom": source.source_id},
        )
    database = InMemoryArrowDatabase()
    cached = source.cached(database)
    assert cached.as_table().equals(source.as_table())
    reopened = source.cached(database)
    rows = reopened.get_all_records()
    assert rows is not None
    assert rows.select(["id", "value"]).equals(source.as_table())


@pytest.mark.parametrize("store", ["memory", "delta"])
@pytest.mark.parametrize(
    "suffix", ["custom", "ab12", "f81d4fae7dec11d0a76500a0c91e6bf6"]
)
def test_a_source_adapter_can_cache_custom_provenance_without_a_generated_id(
    tmp_path: Path, store: str, suffix: str
) -> None:
    """A custom provenance token can describe more than one distinct row."""
    table = pa.table({"id": [1, 2], "value": [10, 20]})
    provenance = {
        f"source_id::{suffix}": "arrow_table_v1:readings",
        f"record_id::{suffix}": "shared",
    }
    source = with_custom_provenance(
        ArrowTableSource(table, record_id_columns="id", source_id="readings"),
        provenance,
    )

    class CustomProvenanceSource:
        """Expose custom provenance without declaring a generated record ID."""

        def __getattr__(self, name: str) -> Any:
            """Delegate source attributes to the wrapped source."""
            return getattr(source, name)

        def as_table(self, **kwargs: Any) -> pa.Table:
            """Return the source table with just the custom provenance pair."""
            rows = source.as_table(**kwargs)
            return rows.drop(
                [
                    name
                    for name in rows.column_names
                    if name.startswith(constants.SYSTEM_TAG_PREFIX)
                    and name.removeprefix(constants.SYSTEM_TAG_PREFIX) not in provenance
                ]
            )

    adapter = cast(SourceProtocol, cast(object, CustomProvenanceSource()))
    database = (
        InMemoryArrowDatabase() if store == "memory" else DeltaTableDatabase(tmp_path)
    )
    path = ("custom_provenance",)
    live = CachedSource(adapter, database, cache_path=path)
    assert live.as_table().sort_by("id").equals(source.as_table())
    assert CachedSource(adapter, database, cache_path=path).as_table().num_rows == 2
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        *source.output_schema(),
    )
    offline = CachedSource(proxy, database, cache_path=path)
    assert offline.head().table.num_rows == 0
    held = offline.get_all_records()
    assert held is not None and held.num_rows == 2
    assert not any(name.startswith(constants.META_PREFIX) for name in held.column_names)


@pytest.mark.parametrize("store", ["memory", "delta"])
@pytest.mark.parametrize("adapter_writes_first", [True, False])
@pytest.mark.parametrize("delivery", ["source", "adapter", "bound-adapter"])
def test_a_transparent_adapter_preserves_the_generated_cache_id(
    tmp_path: Path,
    store: str,
    adapter_writes_first: bool,
    delivery: str,
) -> None:
    """Redelivering through an adapter preserves refusal of later changed rows."""

    def source(value: int) -> ArrowTableSource:
        """Build a single keyed row for delivery through the adapter."""
        return ArrowTableSource(
            pa.table({"id": [1], "value": [value]}),
            record_id_columns="id",
            source_id="readings",
        )

    original = source(10)

    class TransparentSource:
        """Expose a source's table unchanged through a public adapter."""

        def __init__(self, delegate: ArrowTableSource) -> None:
            """Wrap the source for public-interface delegation."""
            self.delegate = delegate

        def __getattr__(self, name: str) -> Any:
            """Delegate only public source attributes."""
            if name.startswith("_"):
                raise AttributeError(name)
            return getattr(self.delegate, name)

    adapter = cast(SourceProtocol, cast(object, TransparentSource(original)))
    database = (
        InMemoryArrowDatabase() if store == "memory" else DeltaTableDatabase(tmp_path)
    )
    first, second = (adapter, original) if adapter_writes_first else (original, adapter)
    seeded = CachedSource(first, database)
    assert seeded.as_table().num_rows == 1
    assert CachedSource(second, database).as_table().num_rows == 1
    before = _stored_cache(seeded, database)
    modified = source(11)
    updated: SourceProtocol = modified
    if delivery != "source":
        updated = cast(SourceProtocol, cast(object, TransparentSource(modified)))
    if delivery == "bound-adapter":
        proxy = SourceProxy(
            modified.source_id,
            modified.content_hash().to_string(),
            modified.pipeline_hash().to_string(),
            *modified.output_schema(),
        )
        proxy.bind(updated)
        updated = proxy
    changed = CachedSource(updated, database)
    assert changed.cache_path == seeded.cache_path
    with pytest.raises(CachedSourceChangedRowError) as refused:
        _ = changed.as_table()
    after = _stored_cache(seeded, database)
    assert after.num_rows == before.num_rows == 1
    assert after.equals(before)
    assert "the source delivered" in str(refused.value)


@pytest.mark.parametrize("reordered", ["stored", "delivered", "both"])
def test_a_changed_row_is_refused_with_reordered_fields(reordered: str) -> None:
    """Match generated record IDs even when a delivery or readback reorders fields."""
    database = (
        InMemoryArrowDatabase()
        if reordered == "delivered"
        else _ReorderedReadDatabase()
    )

    def cached(value: float, *, first: bool = False) -> CachedSource:
        """Control field order for the initial write and later deliveries."""
        source = (
            ArrowTableSource
            if first or reordered == "stored"
            else _ReorderedDeliverySource
        )
        return source(
            pa.table({"id": [1], "value": [value]}),
            record_id_columns="id",
            source_id="readings",
        ).cached(database)

    first = cached(1.0, first=True)
    assert first.as_table().num_rows == 1
    before = _stored_cache(first, database)
    assert cached(1.0).as_table().num_rows == 1
    assert _stored_cache(first, database).equals(before)
    with pytest.raises(CachedSourceChangedRowError, match='"id":1'):
        _ = cached(2.0).as_table()
    assert _stored_cache(first, database).equals(before)


@pytest.mark.parametrize("entry", ["table", "rows", "proxy"])
def test_a_refused_read_leaves_the_refusing_nested_cache_unchanged(
    tmp_path: Path, entry: str
) -> None:
    """Leave the refusing cache intact after inner caches accept a delivery."""
    path = tmp_path / "readings.csv"
    inner_db, middle_db, outer_db = (InMemoryArrowDatabase() for _ in range(3))

    def outer_source(source: CachedSource) -> CachedSource | SourceProxy:
        """Route the outer cache directly or through a bound source proxy."""
        if entry != "proxy":
            return source
        tag_schema, data_schema = source.output_schema()
        proxy = SourceProxy(
            source.source_id,
            source.content_hash().to_string(),
            source.pipeline_hash().to_string(),
            tag_schema,
            data_schema,
        )
        proxy.bind(source)
        return proxy

    _write(path, ROWS[:1])
    first = outer_source(_cached(path, InMemoryArrowDatabase())).cached(outer_db)
    assert _presented(first) == ROWS[:1]
    before = _stored_cache(first, outer_db)
    new: Row = ("s9", 1, 9.0, 90)
    _write(path, [new])
    seed_middle = _cached(path, middle_db)
    assert _presented(seed_middle) == [new]

    changed = _changed(ROWS, ("s1", 1))
    _write(path, changed)
    inner = _cached(path, inner_db)
    middle = inner.cached(middle_db)
    wrapped = outer_source(middle)
    outer = wrapped.cached(outer_db)
    # The inner and middle caches accept the delivery before the outer cache checks it.
    with pytest.raises(CachedSourceChangedRowError):
        if entry == "rows":
            _ = list(outer.iter_data())
        else:
            _ = outer.as_table()
    assert _stored_cache(outer, outer_db).equals(before)
    assert _stored_cache(middle, middle_db).num_rows == 4
    assert _stored_cache(inner, inner_db).num_rows == 3

    accepted = wrapped.cached(InMemoryArrowDatabase())
    assert _presented(accepted) == sorted([*changed, new])


@pytest.mark.parametrize("backend", ["memory", "delta"])
def test_checking_for_new_data_leaves_a_nested_delivery_for_the_read(
    tmp_path: Path, backend: str
) -> None:
    """Freshness leaves a nested append to the consuming read."""
    path = tmp_path / "readings.csv"
    inner_db = (
        DeltaTableDatabase(tmp_path / "inner")
        if backend == "delta"
        else InMemoryArrowDatabase()
    )
    outer_db = InMemoryArrowDatabase()

    _write(path, ROWS[:1])
    seed = _cached(path, outer_db)
    assert _presented(seed) == ROWS[:1]
    outer_before = _stored_cache(seed, outer_db)

    _write(path, ROWS[1:])
    inner = _cached(path, inner_db)
    assert _presented(inner) == ROWS[1:]
    inner_before = _stored_cache(inner, inner_db)
    outer = inner.cached(outer_db)

    _write(path, _changed(ROWS, ("s1", 1)))
    assert outer.check_for_new_data()
    assert _stored_cache(inner, inner_db).equals(inner_before)
    with pytest.raises(CachedSourceChangedRowError):
        _ = outer.as_table()
    assert _stored_cache(inner, inner_db).num_rows == len(ROWS)
    assert _stored_cache(outer, outer_db).equals(outer_before)


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
@pytest.mark.parametrize("depth", [2, 3])
def test_a_nested_conflict_refuses_every_job_rerun(
    tmp_path: Path, orchestrator: str, depth: int
) -> None:
    """Raise on each job retry until a nested source restores the original row."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    caches: list[tuple[CachedSource, InMemoryArrowDatabase]] = []
    source = _csv(path)
    for _ in range(depth):
        cache = InMemoryArrowDatabase()
        source = source.cached(cache)
        caches.append((source, cache))

    database = InMemoryArrowDatabase()
    job = _job(source, database)

    def run() -> None:
        """Run the job through the selected orchestration mode."""
        if orchestrator == "async":
            _ = asyncio.run(job.run_async())
        else:
            _ = job.run()

    run()
    before = [_stored_cache(source, cache) for source, cache in caches]
    stored_before = _stored_tables(database)
    CALLS.clear()
    _write(path, _changed(ROWS, ("s1", 2)))

    for _ in range(2):
        with warnings.catch_warnings():
            warnings.simplefilter("error", SourceCheckFailedWarning)
            with pytest.raises(CachedSourceChangedRowError, match='"session":2'):
                run()
        assert CALLS == []
        assert _stored_tables(database) == stored_before
        for (source, cache), snapshot in zip(caches, before, strict=True):
            assert _stored_cache(source, cache).equals(snapshot)

    _write(path, ROWS)
    run()
    assert CALLS == []


def test_a_refused_keyed_derivation_uses_the_origin_caches_readback() -> None:
    """Keep the origin cache's readback when a keyed derivation refuses a delivery."""
    inner_db, outer_db = InMemoryArrowDatabase(), InMemoryArrowDatabase()

    def nested(value: int, database: InMemoryArrowDatabase) -> DerivedSource:
        """Derive a keyed source over a separately cached origin."""
        origin = ArrowTableSource(
            pa.table({"id": [1], "site": ["lab"], "value": [value]}),
            source_id="origin",
            record_id_columns="id",
            tag_columns=["id", "site"],
            tag_only_columns=True,
        ).cached(database)
        return DerivedSource(
            origin,
            source_id="derived",
            tags_as_data={"site": "copied_site"},
            record_id_columns="id",
        )

    seed = nested(10, InMemoryArrowDatabase()).cached(outer_db)
    assert seed.as_table()["value"].to_pylist() == [10]
    before = _stored_cache(seed, outer_db)
    incoming = nested(20, inner_db)
    outer = incoming.cached(outer_db)

    for _ in range(2):
        with pytest.raises(CachedSourceChangedRowError, match='"id":1'):
            _ = outer.as_table()
        assert _stored_cache(outer, outer_db).equals(before)
        assert len(list(inner_db.list_table_paths(()))) == 1

    accepted = incoming.cached(InMemoryArrowDatabase())
    assert accepted.as_table()["value"].to_pylist() == [20]


@function_pod(output_keys=("total", "extra"))
def _with_extra(value: int | None) -> tuple[int, int | None]:
    """Return the total with an additional nullable output column."""
    return value or 0, 42


@function_pod(output_keys="total")
def _without_extra(value: int | None) -> int:
    """Return just the total."""
    return value or 0


class _SchemaEvolutionSource(DerivedSource):
    """Adapt derived rows to exercise storage evolution without generated tags.

    The generated field names depend on the derived schema. This adapter lets
    the tests vary the user schema while keeping the provenance layout fixed.
    """

    @property
    def _generated_record_id_column(self) -> None:
        return None

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        return super().as_table(columns=replace(config, system_tags=False))


@pytest.mark.parametrize("omit_on_append", [True, False], ids=["omitted", "added"])
def test_a_nested_delta_cache_preserves_schema_evolution(
    tmp_path: Path, omit_on_append: bool
) -> None:
    """Read back the nullable field layout negotiated by nested Delta caches."""

    def source(key: int, *, extra: bool) -> DerivedSource:
        """Build a keyed derivation with an optional nullable output."""
        origin = ArrowTableSource(
            pa.table({"id": [key], "value": [10]}),
            source_id="origin",
            record_id_columns="id",
            tag_columns="id",
            tag_only_columns=True,
        )
        job = PipelineJob(name="origin", database=InMemoryArrowDatabase())
        with job:
            (_with_extra if extra else _without_extra).pod(origin, label="values")
        _ = job.run()
        return _SchemaEvolutionSource(job.nodes["values"], source_id="plain")

    database = DeltaTableDatabase(tmp_path)
    seed = source(1, extra=omit_on_append).cached(database, cache_path=("fixed",))
    assert seed.as_table()["id"].to_pylist() == [1]
    inner = source(2, extra=not omit_on_append).cached(database, cache_path=("fixed",))
    outer = inner.cached(InMemoryArrowDatabase())

    result = outer.as_table().sort_by("id")
    assert result["id"].to_pylist() == [1, 2]
    assert result["extra"].to_pylist() == ([42, None] if omit_on_append else [None, 42])
    assert inner.as_table().sort_by("id").equals(result)


def _derived(table: pa.Table, pod: Any, tags: list[str]) -> DerivedSource:
    """A plain derived source over a job node computed from ``table``."""
    origin = ArrowTableSource(
        table,
        source_id="origin",
        record_id_columns="id",
        tag_columns=tags,
        tag_only_columns=True,
    )
    job = PipelineJob(name="origin", database=InMemoryArrowDatabase())
    with job:
        pod.pod(origin, label="values")
    _ = job.run()
    return _SchemaEvolutionSource(job.nodes["values"], source_id="plain")


@pytest.mark.parametrize("children", [("x", "y"), ("y", "x")])
def test_a_nested_delta_cache_accepts_an_added_nullable_struct_child(
    tmp_path: Path, children: tuple[str, str]
) -> None:
    """Independent review of 76912324: the stored struct has one child, the appended
    rows two. Delta evolves the struct; the check of the delivery, made before the
    write, must not hold the stored rows to the new declaration."""

    def source(key: int, names: tuple[str, ...]) -> DerivedSource:
        """Build a derivation with the requested struct children."""
        values = {"x": key * 10, "y": key * 20}
        payload = pa.StructArray.from_arrays(
            [pa.array([values[name]]) for name in names],
            fields=[pa.field(name, pa.int64()) for name in names],
        )
        table = pa.table(
            {"id": [key], "site": ["lab"], "payload": payload, "value": [key * 3]}
        )
        return _derived(table, _without_extra, ["id", "site", "payload"])

    database = DeltaTableDatabase(tmp_path)
    seed = source(1, ("x",)).cached(database, cache_path=("fixed",))
    assert seed.as_table()["id"].to_pylist() == [1]
    inner = source(2, children).cached(database, cache_path=("fixed",))
    outer = inner.cached(InMemoryArrowDatabase())

    result = outer.as_table().sort_by("id")
    assert result["payload"].to_pylist() == [{"x": 10, "y": None}, {"x": 20, "y": 40}]
    assert result["total"].to_pylist() == [3, 6]
    assert inner.as_table().sort_by("id").equals(result)


@pytest.mark.parametrize("omit_on_append", [True, False], ids=["omitted", "added"])
def test_a_nested_cache_over_a_wrapped_delta_store_preserves_schema_evolution(
    tmp_path: Path, omit_on_append: bool
) -> None:
    """Independent review of 76912324: a Delta store behind the extension-aware
    wrapper appends as Delta does; the store's kind is never read from its class."""
    from orcapod.databases.extension_aware_database import ExtensionAwareDatabase
    from orcapod.semantic_types.universal_converter import UniversalTypeConverter

    def source(key: int, *, extra: bool) -> DerivedSource:
        """Build a derivation with or without the extra output field."""
        table = pa.table({"id": [key], "site": ["lab"], "value": [10], "count": [3]})
        return _derived(
            table.drop(["count"]),
            _with_extra if extra else _without_extra,
            ["id", "site"],
        )

    database = ExtensionAwareDatabase(
        DeltaTableDatabase(tmp_path), UniversalTypeConverter()
    )
    seed = source(1, extra=omit_on_append).cached(database, cache_path=("fixed",))
    assert seed.as_table()["id"].to_pylist() == [1]
    inner = source(2, extra=not omit_on_append).cached(database, cache_path=("fixed",))
    outer = inner.cached(InMemoryArrowDatabase())

    result = outer.as_table().sort_by("id")
    assert result["id"].to_pylist() == [1, 2]
    assert result["extra"].to_pylist() == ([42, None] if omit_on_append else [None, 42])
    assert inner.as_table().sort_by("id").equals(result)


def test_a_positional_derivation_uses_the_delta_caches_readback(
    tmp_path: Path,
) -> None:
    """Assign positions from the origin cache's actual readback order."""
    inner_db = DeltaTableDatabase(tmp_path / "inner")
    outer_db = InMemoryArrowDatabase()

    def nested(ids: list[int]) -> tuple[CachedSource, CachedSource]:
        """Build a keyed origin cache and a positional derived cache."""
        inner = ArrowTableSource(
            pa.table({"id": ids, "value": ids}),
            source_id="readings",
            record_id_columns="id",
            tag_columns="id",
            tag_only_columns=True,
        ).cached(inner_db)
        derived = DerivedSource(
            inner,
            source_id="derived",
            tags_as_data={"id": "copied_id"},
            record_id_columns=(),
        )
        return inner, derived.cached(outer_db)

    initial_inner, initial_outer = nested([1])
    _ = initial_outer.as_table()
    assert _stored_cache(initial_inner, inner_db).num_rows == 1

    updated_inner, updated_outer = nested([1, 2])
    try:
        presented = updated_outer.as_table()
    except CachedSourceChangedRowError as error:
        assert "row_0" in str(error)
        assert updated_inner.as_table()["id"].to_pylist() == [2, 1]
        assert _stored_cache(updated_outer, outer_db).num_rows == 1
    else:
        assert updated_inner.as_table()["id"].to_pylist() == [1, 2]
        assert presented.sort_by("copied_id")["copied_id"].to_pylist() == [1, 2]
    assert _stored_cache(updated_inner, inner_db).num_rows == 2


@pytest.mark.parametrize(
    ("name", "source_tag"),
    [
        ("record_id_extra", None),
        ("record_id", None),
        ("record_id::custom", None),
        pytest.param("record_id::custom", "source_id::custom", id="matched-pair"),
        pytest.param(
            "record_id::" + "a1" * 32, "source_id::" + "a1" * 32, id="hex-pair"
        ),
    ],
)
def test_a_custom_record_id_like_tag_cannot_mask_a_changed_row(
    name: str, source_tag: str | None
) -> None:
    """Use the generated record ID even when a custom tag looks like one."""
    cache = InMemoryArrowDatabase()

    def cached(value: float, tag: str) -> CachedSource:
        """Attach record-like custom provenance alongside the generated ID."""
        schema = pa.schema(
            [
                pa.field("subject", pa.large_string()),
                pa.field("session", pa.int64()),
                pa.field("value", pa.float64()),
                pa.field("count", pa.int64()),
            ]
        )
        row = {"subject": "s1", "session": 1, "value": value, "count": 10}
        custom = {name: tag}
        if source_tag is not None:
            custom[source_tag] = "arrow_table_v1:readings"
        table = pa.Table.from_pylist([row], schema=schema)
        source = ArrowTableSource(
            table,
            tag_columns=["subject", "session"],
            tag_only_columns=True,
            record_id_columns=["subject", "session"],
            source_id="readings",
        )
        return with_custom_provenance(source, custom).cached(cache)

    first = cached(1.0, "before")
    assert _presented(first) == ROWS[:1]
    before = _cache_rows(first, cache)

    changed = cached(1.5, "after")
    with pytest.raises(CachedSourceChangedRowError, match='"session":1'):
        _ = changed.as_table()
    assert _cache_rows(changed, cache) == before


# ---------------------------------------------------------------------------
# The recorded-at column
# ---------------------------------------------------------------------------


def test_sqlite_refuses_the_source_cache_timestamp_at_construction(
    tmp_path: Path,
) -> None:
    """Reject SQLite when it cannot store the cache write timestamp type."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    cache = ConnectorArrowDatabase(SQLiteConnector())
    with pytest.raises(UnstorableColumnError, match=SOURCE_RECORDED_AT_COL):
        _ = _cached(path, cache)
    assert list(cache.list_table_paths(())) == []


@pytest.mark.parametrize("ingest", [False, True], ids=["read", "ingest"])
@pytest.mark.parametrize("committed", [False, True], ids=["pending", "committed"])
def test_a_prerelease_source_cache_without_recorded_at_requires_rebuild(
    tmp_path: Path, ingest: bool, committed: bool
) -> None:
    """Require a new cache when a stored table lacks the write timestamp."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    current_db = InMemoryArrowDatabase()
    current = _cached(path, current_db)
    assert _presented(current) == sorted(ROWS)
    prerelease = _stored_cache(current, current_db).drop([SOURCE_RECORDED_AT_COL])
    _write(path, [*ROWS, ("s2", 2, 4.0, 40)])

    old_db = InMemoryArrowDatabase()
    old = _cached(path, old_db)
    old_db.add_records(
        old.cache_path,
        prerelease,
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        flush=committed,
    )
    with pytest.raises(
        InputValidationError, match=r"sdb_v2.*__recorded_at.*[Rr]ebuild"
    ):
        if ingest:
            _ = old.as_table()
        else:
            _ = old.get_all_records()
    assert _stored_cache(old, old_db).equals(prerelease)


@pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
def test_every_cached_row_records_when_it_was_written(
    tmp_path: Path, arrangement: str, cache_clock: type[_CacheClock]
) -> None:
    """Keep first-write timestamps across redelivery and give new rows a fresh time."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    _write(path, ROWS, arrangement)
    first = _cached(path, cache, arrangement)
    _ = first.as_table()

    assert SOURCE_RECORDED_AT_COL == "__recorded_at"
    assert first.cache_path[-1] == SOURCE_DB_SCHEMA_VERSION == "sdb_v2"
    stored = _stored_cache(first, cache)
    field = stored.schema.field(SOURCE_RECORDED_AT_COL)
    assert field.type == pa.timestamp("us", tz="UTC")
    assert not field.nullable
    times = cast("list[datetime]", stored.column(SOURCE_RECORDED_AT_COL).to_pylist())
    assert times == [cache_clock.instant] * len(ROWS)

    # A later write: the rows already cached keep their time, the new row has its own.
    cache_clock.instant = cache_clock.later
    new: Row = ("s2", 2, 4.0, 40)
    _write(path, [*ROWS, new], arrangement)
    second = _cached(path, cache, arrangement)
    _ = second.as_table()
    by_key = {
        (r["subject"], r["session"]): r[SOURCE_RECORDED_AT_COL]
        for r in _stored_cache(second, cache).to_pylist()
    }
    assert {by_key[(s, n)] for s, n, _, _ in ROWS} == {times[0]}
    assert by_key[("s2", 2)] == cache_clock.later


def test_the_recorded_at_column_is_in_nothing_a_read_presents(tmp_path: Path) -> None:
    """Omit the storage timestamp from public cache read formats."""
    path = tmp_path / "readings.csv"
    cache = InMemoryArrowDatabase()
    _write(path, ROWS)
    cached = _cached(path, cache)
    plain = _csv(path)

    assert cached.keys(all_info=True) == plain.keys(all_info=True)
    assert cached.output_schema(all_info=True) == plain.output_schema(all_info=True)
    table = cached.as_table(all_info=True)
    assert table.schema.names == plain.as_table(all_info=True).schema.names
    assert SOURCE_RECORDED_AT_COL not in table.schema.names
    records = cached.get_all_records()
    assert records is not None
    assert SOURCE_RECORDED_AT_COL not in records.schema.names
    assert not any(
        name.startswith(constants.META_PREFIX) for name in records.schema.names
    )
    for tag, data in cached.iter_data():
        assert SOURCE_RECORDED_AT_COL not in tag.as_dict(all_info=True)
        assert SOURCE_RECORDED_AT_COL not in data.as_dict(all_info=True)
    assert (
        SOURCE_RECORDED_AT_COL not in cached.head(3, all_info=True).table.schema.names
    )


def test_the_time_of_writing_is_in_no_hash(
    tmp_path: Path, cache_clock: type[_CacheClock]
) -> None:
    """Two caches written at two times hold and present the same hashes."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)
    plain = _csv(path)

    def cached_now() -> tuple[CachedSource, pa.Table, pa.Table]:
        """Capture public and stored rows at the current test clock time."""
        cache = InMemoryArrowDatabase()
        source = _cached(path, cache)
        presented = source.as_table(all_info=True).sort_by(
            [("subject", "ascending"), ("session", "ascending")]
        )
        stored = _stored_cache(source, cache).sort_by(
            [("subject", "ascending"), ("session", "ascending")]
        )
        return source, presented, stored

    early, early_rows, early_stored = cached_now()
    cache_clock.instant = cache_clock.later
    late, late_rows, late_stored = cached_now()
    assert (
        early_stored.column(SOURCE_RECORDED_AT_COL).to_pylist()
        != late_stored.column(SOURCE_RECORDED_AT_COL).to_pylist()
    )

    assert early.content_hash() == late.content_hash() == plain.content_hash()
    assert early.pipeline_hash() == late.pipeline_hash() == plain.pipeline_hash()
    assert early.source_id == late.source_id == plain.source_id
    assert early.cache_path == late.cache_path
    # Every presented cell: values, record ids, tokens, row content hashes.
    assert early_rows.equals(late_rows)
    assert early_rows.equals(
        plain.as_table(all_info=True).sort_by(
            [("subject", "ascending"), ("session", "ascending")]
        )
    )
    # The stored record hashes, and every stored column but the time.
    assert early_stored.drop([SOURCE_RECORDED_AT_COL]).equals(
        late_stored.drop([SOURCE_RECORDED_AT_COL])
    )
    for (early_tag, early_data), (late_tag, late_data) in zip(
        sorted(early.iter_data(), key=lambda pair: str(pair[0].as_dict())),
        sorted(late.iter_data(), key=lambda pair: str(pair[0].as_dict())),
        strict=True,
    ):
        assert early_tag.content_hash() == late_tag.content_hash()
        assert early_data.content_hash() == late_data.content_hash()


@pytest.mark.parametrize("orchestrator", list(ORCHESTRATORS))
def test_downstream_ids_do_not_follow_the_time_of_writing(
    tmp_path: Path, orchestrator: str, cache_clock: type[_CacheClock]
) -> None:
    """A job over a cache written earlier stores what a job over a fresh cache does."""
    path = tmp_path / "readings.csv"
    _write(path, ROWS)

    def node_rows() -> tuple[Any, list[dict[str, Any]], list[bytes]]:
        """Capture the node hash, public rows and stored instance IDs."""
        database = InMemoryArrowDatabase()
        job = _job(_cached(path, InMemoryArrowDatabase()), database)
        _ = _run(job, orchestrator)
        node = job.nodes["summary"]
        rows = node.as_table(columns={"system_tags": True}).to_pylist()
        # The id the node's pipeline table keeps each row under: the instance id
        # covers the input's tags, system tags, values and source-info tokens.
        (pipeline_path,) = [
            path for path in database.list_table_paths(()) if path[-1] == "pdb_v2"
        ]
        stored = database.get_all_records(tuple(pipeline_path))
        assert stored is not None
        ids = sorted(
            cast("list[bytes]", stored.column("__pipeline_instance_id").to_pylist())
        )
        return (
            node.content_hash(),
            sorted(rows, key=lambda r: (r["subject"], r["session"])),
            ids,
        )

    early = node_rows()
    assert len(early[2]) == 3
    cache_clock.instant = cache_clock.later
    assert node_rows() == early
