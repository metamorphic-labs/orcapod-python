"""Count SDK calls for sources and jobs using the repository's spiral-sdk fake.

Construction and each freshness check get metadata from one lookup (ITL-1350).
A read makes no metadata call: it scans the table handle kept from the build, a
snapshot of the pinned version, which a check replaces when it pins a newer one
(ITL-1774). The source reuses its SDK client (ITL-1431).
"""

from __future__ import annotations

import asyncio
import collections
import gc
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.databases import (
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.schema_table import SCHEMA_TABLE
from orcapod.errors import InputValidationError
from orcapod.operators import SelectColumns
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk

_PROJECT = "lookups"
# Two key columns (tags) and two data columns, in two arrangements: the key order of the
# table and the column layout of its rows (CodeRabbit on #479, the several-items rule).
ARRANGEMENTS: dict[str, tuple[list[str], list[str]]] = {
    # name: (key columns in key order, column layout)
    "keys_first": (["subject", "k"], ["subject", "k", "x", "y"]),
    "reversed": (["k", "subject"], ["y", "x", "k", "subject"]),
}
# The source's tag roles: every key a plain tag, or every key a data-tag (the default).
ROLES: dict[str, bool | tuple[str, ...]] = {"plain": True, "data_tags": ()}
_FIELDS = {
    "subject": pa.field("subject", pa.large_string(), nullable=False),
    "k": pa.field("k", pa.int64(), nullable=False),
    "x": pa.field("x", pa.int64(), nullable=False),
    "y": pa.field("y", pa.large_string(), nullable=True),
}
# What is counted: "client" built; "lookup" of the user's table by name; "open_schemas" and
# "read_schemas", the opening of the dataset's schema table and the reads of its rows;
# "schema" of the user's table; "open_version", the opening of another version of it by
# id; "scan" of its rows and "count" of its keys.


def _schema(layout: list[str]) -> pa.Schema:
    return pa.schema([_FIELDS[name] for name in layout])


def _keys(keys: list[str]) -> pa.Schema:
    return pa.schema([_FIELDS[name] for name in keys])


def _rows(layout: list[str], ks: list[int]) -> pa.Table:
    values = {
        "subject": [f"s{k % 2}" for k in ks],
        "k": ks,
        "x": [10 * k for k in ks],
        "y": [f"v{k}" for k in ks],
    }
    return pa.table({name: values[name] for name in layout}, schema=_schema(layout))


@pytest.fixture(params=sorted(ARRANGEMENTS))
def calls(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[collections.Counter[str]]:
    """A fake project with table ``default.t`` in one arrangement; counts the SDK
    calls made on it."""
    keys, layout = ARRANGEMENTS[request.param]
    counts: collections.Counter[str] = collections.Counter()

    def is_schemas(name: str) -> bool:
        return name == SCHEMA_TABLE

    def lookup_label(args: tuple[Any, ...], kwargs: Any) -> str:  # pyright: ignore[reportExplicitAny]  # the call's
        return "open_schemas" if is_schemas(args[3]) else "lookup"

    def handle_label(user: str) -> Callable[..., str | None]:
        def label(args: tuple[Any, ...], kwargs: Any) -> str | None:  # pyright: ignore[reportExplicitAny]  # the call's
            if is_schemas(args[0]._table["name"]):
                return "read_schemas" if user == "scan" else None
            columns = args[1] if len(args) > 1 else kwargs.get("columns")
            return "count" if user == "scan" and columns else user

        return label

    counted: dict[tuple[type, str], Callable[..., str | None]] = {
        (fake_spiral_sdk.FakeClient, "__init__"): lambda args, kwargs: "client",
        (fake_spiral_sdk.FakeClient, "keyed_table"): lookup_label,
        (fake_spiral_sdk.FakeClient, "keyed_table_by_id"): lambda args, kwargs: (
            "open_version"
        ),
        (fake_spiral_sdk.FakeKeyedTable, "schema"): handle_label("schema"),
        (fake_spiral_sdk.FakeKeyedTable, "scan"): handle_label("scan"),
    }
    for (cls, name), label_of in counted.items():
        original: Callable[..., Any] = getattr(cls, name)  # pyright: ignore[reportExplicitAny]  # the fake's method

        def wrapper(
            *args: Any,  # pyright: ignore[reportExplicitAny]  # passed through
            _original: Callable[..., Any] = original,  # pyright: ignore[reportExplicitAny]
            _label_of: Callable[..., str | None] = label_of,
            **kwargs: Any,  # pyright: ignore[reportExplicitAny]
        ) -> Any:  # pyright: ignore[reportExplicitAny]
            label = _label_of(args, kwargs)
            if label is not None:
                counts[label] += 1
            return _original(*args, **kwargs)

        monkeypatch.setattr(cls, name, wrapper)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        table = project.create_table("default.t", key_schema=_keys(keys))
        table.write(_rows(layout, [0, 1, 2]))
        table.record(_schema(layout))
        _ARRANGED["keys"], _ARRANGED["layout"] = keys, layout
        counts.clear()
        yield counts


# The arrangement the current ``calls`` fixture built (for the recreation test).
_ARRANGED: dict[str, list[str]] = {}


def _source(role: str, **kwargs: Any) -> SpiralDBTableSource:  # pyright: ignore[reportExplicitAny]  # options
    return SpiralDBTableSource(
        project_id=_PROJECT, table_name="t", tag_only_columns=ROLES[role], **kwargs
    )


def _sync_and_async_rows(source: SpiralDBTableSource) -> tuple[list[Any], list[Any]]:  # pyright: ignore[reportExplicitAny]  # rows
    """Every row through the public sync and async reads, tags and data merged."""

    def merged(tag: Any, data: Any) -> tuple[tuple[str, Any], ...]:  # pyright: ignore[reportExplicitAny]
        return tuple(sorted({**tag.as_dict(), **data.as_dict()}.items()))

    async def collect() -> list[Any]:  # pyright: ignore[reportExplicitAny]
        return [merged(t, d) async for t, d in source.async_iter_data()]

    sync = [merged(t, d) for t, d in source.iter_data()]
    return sync, asyncio.run(collect())


def _expected_rows(ks: list[int]) -> list[Any]:  # pyright: ignore[reportExplicitAny]  # rows
    """The rows of ``_rows(..., ks)``, written out independently, tags and data merged."""
    return sorted(
        tuple(
            sorted({"subject": f"s{k % 2}", "k": k, "x": 10 * k, "y": f"v{k}"}.items())
        )
        for k in ks
    )


@pytest.mark.parametrize("role", sorted(ROLES))
def test_a_source_looks_its_table_up_once_to_build(
    calls: collections.Counter[str], role: str
) -> None:
    source = _source(role)
    # Before ITL-1350: 4 lookups (key, id, schema, version).
    assert calls == {
        "client": 1,
        "lookup": 1,
        "schema": 1,
        "open_schemas": 1,
        "read_schemas": 1,
    }
    # Its reads are those of every source: the key order, layout and role it has.
    tags, data = source.keys()
    assert set(tags) == {"subject", "k"}
    assert {"x", "y"} <= set(data)
    assert (set(tags) <= set(data)) == (role == "data_tags")
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])


@pytest.mark.parametrize("role", sorted(ROLES))
def test_a_source_with_a_given_version_reads_no_version(
    calls: collections.Counter[str], role: str
) -> None:
    _source(role, asof=1)
    # Before ITL-1350: 3 lookups (key, id, schema).
    assert calls == {
        "client": 1,
        "lookup": 1,
        "schema": 1,
        "open_schemas": 1,
        "read_schemas": 1,
    }


@pytest.mark.parametrize("role", sorted(ROLES))
def test_each_check_looks_the_table_up_once(
    calls: collections.Counter[str], role: str
) -> None:
    source = _source(role)
    for _ in range(2):
        calls.clear()
        assert source.check_for_new_data() is False
        # Before ITL-1350: 3 lookups (id, schema, version). Before ITL-1791 the
        # unchanged version's schema was read again too ("schema": 1); the schema
        # table is still opened, so a schema recorded again is found.
        assert calls == {"lookup": 1, "open_schemas": 1}
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])


@pytest.mark.parametrize("role", sorted(ROLES))
def test_an_unchanged_check_reuses_the_pinned_schema(
    calls: collections.Counter[str], role: str
) -> None:
    """ITL-1791: a check of an unchanged version reads no schema of the table; a check
    that pins a newer version reads that version's schema once."""
    source = _source(role)
    for _ in range(3):
        calls.clear()
        assert source.check_for_new_data() is False
        assert calls == {"lookup": 1, "open_schemas": 1}
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    calls.clear()
    assert source.check_for_new_data() is True
    assert calls == {"lookup": 1, "open_schemas": 1, "schema": 1}
    for _ in range(2):
        calls.clear()
        assert source.check_for_new_data() is False
        assert calls == {"lookup": 1, "open_schemas": 1}
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2, 3])


@pytest.mark.parametrize("already_historical", [False, True])
@pytest.mark.parametrize("role", sorted(ROLES))
def test_a_check_of_a_given_version_reuses_its_snapshot(
    calls: collections.Counter[str], role: str, already_historical: bool
) -> None:
    """ITL-1791: a source built with ``asof`` keeps its version's handle and schema
    across checks, also once the table has a newer version; its record is read again."""
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    if already_historical:
        table.write(_rows(_ARRANGED["layout"], [3]))
    source = _source(role, asof=1)
    table.write(_rows(_ARRANGED["layout"], [4]))
    for _ in range(2):
        calls.clear()
        assert source.check_for_new_data() is False
        assert calls == {"lookup": 1, "open_schemas": 1}
    assert source.pinned_version == 1
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])


@pytest.mark.parametrize("arrangement", sorted(ARRANGEMENTS))
@pytest.mark.parametrize("initial_version", [0, 1], ids=["empty", "written"])
def test_a_check_reopens_an_asof_that_was_ahead_of_the_latest_version(
    tmp_path: Path, arrangement: str, initial_version: int
) -> None:
    """Refuse a schema change at the requested version and keep refusing after it."""
    keys, layout = ARRANGEMENTS[arrangement]
    requested = initial_version + 1
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
            "default.t", key_schema=_keys(keys)
        )
        if initial_version:
            table.write(_rows(layout, [1]))
        with _source("data_tags", asof=requested) as source:
            assert source.check_for_new_data() is False
            assert source.pinned_version == requested
            if initial_version:
                sync, async_ = _sync_and_async_rows(source)
                assert sync == async_ == _expected_rows([1])
            for key in (2, 3):
                widened = _rows(layout, [key]).append_column("extra", pa.array([key]))
                table.write(widened)
                with pytest.raises(ValueError, match="the table has columns") as check:
                    _ = source.check_for_new_data()
                for read in _bare_reads(source).values():
                    with pytest.raises(
                        ValueError, match="the table has columns"
                    ) as held:
                        _ = read()
                    assert held.value is check.value


def test_a_moving_source_retains_only_its_pinned_snapshot(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """ITL-1791: reuse is bounded to the snapshot a check reads. Across many version
    advances a source keeps the SDK handle of its pinned version only, as before
    ITL-1791, and an unchanged check still reads no schema of the table."""
    handles: list[weakref.ReferenceType[fake_spiral_sdk.FakeKeyedTable]] = []
    original = fake_spiral_sdk.FakeKeyedTable.__init__

    def track(
        handle: fake_spiral_sdk.FakeKeyedTable, *args: Any, **kwargs: Any
    ) -> None:  # pyright: ignore[reportExplicitAny]  # passed through
        original(handle, *args, **kwargs)
        handles.append(weakref.ref(handle))

    monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "__init__", track)
    source = _source("plain")
    external = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table_id = external.table_id

    def retained() -> list[str]:
        gc.collect()
        alive = (ref() for ref in handles)
        return sorted(
            h.version_id for h in alive if h is not None and h.resource_id == table_id
        )

    first = source.pinned_version
    for advance in range(12):
        external.write(_rows(_ARRANGED["layout"], [3 + advance]))
        assert source.check_for_new_data() is True
        calls.clear()
        assert source.check_for_new_data() is False
        assert calls == {"lookup": 1, "open_schemas": 1}
        assert retained() == [str(source.pinned_version)]
    assert source.pinned_version is not None and first is not None
    assert source.pinned_version == first + 12
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows(list(range(15)))


def test_a_refusal_of_a_recorded_schema_is_held_until_a_check_accepts_it(
    calls: collections.Counter[str],
) -> None:
    """ITL-1791 keeps ITL-1774's held refusals: a schema recorded again (no row written,
    so the table's version is unchanged) is refused by the next check and by every
    read; once the record is put back, a check accepts the table and reads work."""
    source = _source("plain")
    layout = _ARRANGED["layout"]
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.record(
        pa.schema(
            [
                _FIELDS[name].with_nullable(True) if name == "x" else _FIELDS[name]
                for name in layout
            ]
        )
    )
    with pytest.raises(ValueError, match="the table has column .x."):
        source.check_for_new_data()
    for read in _bare_reads(source).values():
        with pytest.raises(ValueError, match="the table has column .x."):
            read()
    table.record(_schema(layout))
    calls.clear()
    assert source.check_for_new_data() is False
    assert calls == {"lookup": 1, "open_schemas": 1, "read_schemas": 1}
    sync, async_ = _sync_and_async_rows(source)
    assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])


@pytest.mark.parametrize("role", sorted(ROLES))
def test_a_check_still_finds_a_table_created_again(
    calls: collections.Counter[str], role: str
) -> None:
    source = _source(role)
    keys, layout = _ARRANGED["keys"], _ARRANGED["layout"]
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    project.drop_table("default.t")
    again = project.create_table("default.t", key_schema=_keys(keys))
    again.write(_rows(layout, [0, 1, 2, 3]))
    again.record(_schema(layout))
    calls.clear()
    with pytest.raises(ValueError, match="dropped and created again"):
        source.check_for_new_data()
    # Refused on the id, before the new table's schema or version is read.
    assert calls == {"lookup": 1}


def test_missing_table_matches_source_diagnostic(
    calls: collections.Counter[str],
) -> None:
    with pytest.raises(ValueError) as exc:
        SpiralDBTableSource(project_id=_PROJECT, table_name="missing")
    assert type(exc.value) is ValueError
    assert str(exc.value) == (
        f"SpiralDB project {_PROJECT!r}, dataset 'default': "
        "Table 'missing' not found in database."
    )
    assert calls == {"lookup": 1, "client": 1}


def test_lookup_preserves_unrelated_sdk_errors(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    error = ValueError("Invalid SDK configuration")

    def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    monkeypatch.setattr(fake_spiral_sdk.FakeClient, "keyed_table", fail)
    with pytest.raises(ValueError) as exc:
        _source("plain")
    assert exc.value is error
    assert calls == {"client": 1}


def test_restricted_copy_keeps_client_after_parent_closes(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain")
    restricted = source.where(subject="s0")
    source.close()
    calls.clear()
    assert sorted(cast("list[int]", restricted.as_table()["k"].to_pylist())) == [0, 2]
    # The copy reads the parent's pinned handle through its own connector.
    assert calls == {"scan": 1}
    restricted.close()


def test_invalid_where_releases_client_with_exception_retained(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    clients: list[weakref.ReferenceType[fake_spiral_sdk.FakeClient]] = []
    original = fake_spiral_sdk.FakeClient.__init__

    def track(
        sdk: fake_spiral_sdk.FakeClient,
        *,
        api_url: str | None = None,
    ) -> None:
        original(sdk, api_url=api_url)
        clients.append(weakref.ref(sdk))

    monkeypatch.setattr(fake_spiral_sdk.FakeClient, "__init__", track)
    source = _source("plain")
    assert len(clients) == 1 and clients[0]() is not None
    with pytest.raises(ValueError, match="missing_column") as held:
        source.where(missing_column=1)

    source.close()
    gc.collect()
    assert held.value.__traceback__ is not None
    assert clients[0]() is None


@pytest.mark.parametrize("restricted", [False, True])
@pytest.mark.parametrize("async_read", [False, True])
def test_each_read_resolves_once_and_reuses_its_client(
    calls: collections.Counter[str], restricted: bool, async_read: bool
) -> None:
    source = _source("data_tags", where={"subject": "s0"} if restricted else None)
    expected = [0, 2] if restricted else [0, 1, 2]

    async def collect() -> list[int]:
        keys: list[int] = []
        async for tag, _ in source.async_iter_data():
            key = tag.as_dict()["k"]
            assert isinstance(key, int)
            keys.append(key)
        return keys

    for round_ in range(2):
        calls.clear()
        keys = (
            asyncio.run(collect())
            if async_read
            else cast("list[int]", source.as_table()["k"].to_pylist())
        )
        assert sorted(keys) == expected
        # No lookup, schema or schema-table read: the pinned handle is reused. Only a
        # read that hands rows on before it ends counts first; as_table counts as it
        # reads (ITL-1457).
        counted = async_read and not restricted and not round_
        assert calls == {"scan": 1} | ({"count": 1} if counted else {})

    calls.clear()
    head = source.head(1)
    assert head.table.num_rows == 1
    if restricted:
        # A matching count is possible only when subject leads the key.
        count_here = _ARRANGED["keys"][0] == "subject"
        assert head.total_rows == (len(expected) if count_here else None)
    else:
        assert head.total_rows == len(expected)
        # The first async read already cached the unrestricted count.
        count_here = not async_read
    assert calls == {"scan": 1} | ({"count": 1} if count_here else {})


@pytest.mark.parametrize(
    ("dataset", "name"),
    [("default", ""), ("", "t"), ("default", "default.t"), ("default.extra", "t")],
)
def test_source_rejects_malformed_names_before_sdk_lookup(
    calls: collections.Counter[str], dataset: str, name: str
) -> None:
    """Empty or already qualified names keep the source's missing-table diagnostic."""
    with pytest.raises(ValueError) as exc:
        SpiralDBTableSource(
            _PROJECT, name, dataset=dataset, source_id="explicit-source"
        )
    assert type(exc.value) is ValueError
    assert str(exc.value) == (
        f"SpiralDB project {_PROJECT!r}, dataset {dataset!r}: "
        f"Table {name!r} not found in database."
    )
    assert calls["lookup"] == calls["open_schemas"] == calls["scan"] == 0


def _write_scope_table(root_layout: list[str], value: int) -> str:
    """Write the same-shaped table with a recognizable value in this fake endpoint."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    table = project.create_table("default.t", key_schema=_keys(["subject", "k"]))
    rows = _rows(root_layout, [0])
    rows = rows.set_column(
        rows.schema.get_field_index("x"),
        _FIELDS["x"],
        pa.array([value], type=pa.int64()),
    )
    table.write(rows)
    table.record(rows.schema)
    return table.table_id


async def _async_x(source: SpiralDBTableSource) -> list[object]:
    """Return the x values from a public asynchronous source read."""
    return [data.as_dict()["x"] async for _, data in source.async_iter_data()]


@pytest.mark.parametrize("async_read", [False, True])
def test_copy_keeps_its_original_endpoint(tmp_path: Path, async_read: bool) -> None:
    layout = ["subject", "k", "x", "y"]
    with fake_spiral_sdk.install(tmp_path / "endpoint-a"):
        original_id = _write_scope_table(layout, 14)
        source = _source("plain", asof=1)
        restricted = source.where(subject="s0")
        assert restricted.table_id == original_id

    with fake_spiral_sdk.install(tmp_path / "endpoint-b"):
        assert _write_scope_table(layout, 29) != original_id
        if async_read:
            assert asyncio.run(_async_x(restricted)) == [14]
        else:
            assert restricted.as_table()["x"].to_pylist() == [14]


def _replace_the_table() -> None:
    """Drop ``default.t`` and create it again under the same name, with one row."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    project.drop_table("default.t")
    keys, layout = _ARRANGED["keys"], _ARRANGED["layout"]
    replacement = project.create_table("default.t", key_schema=_keys(keys))
    replacement.write(_rows(layout, [0]))
    replacement.record(_schema(layout))


def _bare_reads(source: SpiralDBTableSource) -> dict[str, Callable[[], object]]:
    """Every public read of a source on its own, outside a run."""
    return {
        "table": source.as_table,
        "iter": lambda: list(source.iter_data()),
        "async": lambda: asyncio.run(_async_x(source)),
        "head": lambda: source.head(1),
        "count": lambda: source.row_count_estimate,
    }


@pytest.mark.parametrize("asof", [None, 1])
@pytest.mark.parametrize("mode", ["table", "iter", "async", "head", "count"])
def test_a_bare_read_of_a_replaced_table_reads_only_the_pinned_snapshot(
    calls: collections.Counter[str], asof: int | None, mode: str
) -> None:
    """ITL-1774: a read outside a run scans the pinned snapshot of the source's own
    table id, never the table now under the name. The fake removes a dropped table's
    versions, so the pinned snapshot cannot be read: the read raises an error that
    names the table, and returns no row."""
    source = _source("plain", asof=asof)
    _replace_the_table()
    calls.clear()
    with pytest.raises(Exception) as raised:  # noqa: B017  # the store's own error
        reads = _bare_reads(source)[mode]()
        pytest.fail(f"a gone snapshot was read as {reads!r}")
    assert f"{_PROJECT}/default/t" in " ".join(getattr(raised.value, "__notes__", []))
    # No lookup: the replacement under the name is never opened by a read.
    assert "lookup" not in calls


@pytest.mark.parametrize("mode", ["table", "iter", "async", "head", "count"])
def test_a_bare_read_never_sees_a_version_newer_than_the_pinned_one(
    calls: collections.Counter[str], mode: str
) -> None:
    """ITL-1774: rows written after the source pinned its version are read only after
    a check pins the newer version (the handle is replaced with it)."""
    source = _source("plain")
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    calls.clear()
    _bare_reads(source)[mode]()
    assert "lookup" not in calls
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2]
    assert source.row_count_estimate == 3
    assert source.check_for_new_data()
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2, 3]
    assert source.row_count_estimate == 4


@pytest.mark.parametrize("run", ["sync", "async", "node", "load_only"])
def test_a_run_over_a_replaced_table_refuses_before_scanning(
    calls: collections.Counter[str], run: str
) -> None:
    """A run checks its sources first, and the check refuses a table dropped and
    created again before any row is scanned (ITL-1774 moved the refusal from each
    read to the check)."""
    source = _source("plain")
    job = PipelineJob(name="lookups", database=InMemoryArrowDatabase())
    with job:
        SelectColumns(["subject", "k", "x", "y"])(source, label="read")
    _replace_the_table()
    runs: dict[str, Callable[[], object]] = {
        "sync": job.run,
        "async": lambda: job.run(orchestrator=AsyncPipelineOrchestrator()),
        "node": job.nodes["read"].run,
        "load_only": lambda: job.run(load_only=True),
    }
    calls.clear()
    with pytest.raises(ValueError, match="dropped and created again"):
        runs[run]()
    assert "scan" not in calls and "count" not in calls


def test_two_async_job_readers_use_the_restricted_sources_endpoint(
    tmp_path: Path,
) -> None:
    layout = ["subject", "k", "x", "y"]
    with fake_spiral_sdk.install(tmp_path / "endpoint-a"):
        _write_scope_table(layout, 14)
        restricted = _source("plain", asof=1).where(subject="s0")
    with fake_spiral_sdk.install(tmp_path / "endpoint-b"):
        _write_scope_table(layout, 29)
        job = PipelineJob(name="two-readers", database=InMemoryArrowDatabase())
        with job:
            SelectColumns(["subject", "x"])(restricted, label="left")
            SelectColumns(["k", "x"])(restricted, label="right")
        start = len(fake_spiral_sdk.scan_log) + len(fake_spiral_sdk.count_log)
        job.run(orchestrator=AsyncPipelineOrchestrator())
        assert job.nodes["left"].as_table()["x"].to_pylist() == [14]
        assert job.nodes["right"].as_table()["x"].to_pylist() == [14]
        # The async job fans one scan out to both readers of this source. Both read
        # only selected columns, so it is a scan of some columns (ITL-1798), which
        # the fake logs beside its counts.
        scans = len(fake_spiral_sdk.scan_log) + len(fake_spiral_sdk.count_log)
        assert scans - start == 1
        assert fake_spiral_sdk.count_log[-1].columns is not None
        assert "y" not in fake_spiral_sdk.count_log[-1].columns


@pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator])
def test_job_reuses_client_but_refreshes_table_each_run(
    calls: collections.Counter[str],
    orchestrator: type[AsyncPipelineOrchestrator] | None,
) -> None:
    source = _source("data_tags")
    job = PipelineJob(name="lookups", database=InMemoryArrowDatabase())
    with job:
        SelectColumns(["subject", "k", "x", "y"])(source, label="read")
    runner = orchestrator() if orchestrator is not None else None

    calls.clear()
    job.run(orchestrator=runner)
    assert job.nodes["read"].as_table().num_rows == 3
    # The run's check looks the table up once; its read reuses the pinned handle, and
    # the unchanged version's schema is the pinned handle's (ITL-1791). The sync run
    # reads the whole table at once and counts as it reads (ITL-1457).
    assert calls == {
        "lookup": 1,
        "open_schemas": 1,
        "scan": 1,
    } | ({"count": 1} if orchestrator is not None else {})

    calls.clear()
    job.run(orchestrator=runner)
    assert calls == {"lookup": 1, "open_schemas": 1}


def test_freshness_catches_metadata_schema_changes(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain")
    layout = _ARRANGED["layout"]
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    changed = pa.schema(
        [
            _FIELDS[name].with_nullable(True) if name == "x" else _FIELDS[name]
            for name in layout
        ]
    )
    table.record(changed)
    calls.clear()
    with pytest.raises(ValueError, match="the table has column .x."):
        source.check_for_new_data()
    # The recorded schema is read again; the unchanged version's own schema is the
    # pinned handle's (ITL-1791).
    assert calls == {"lookup": 1, "open_schemas": 1, "read_schemas": 1}
    # Every later read refuses too, before it scans (ITL-1774).
    calls.clear()
    for read in _bare_reads(source).values():
        with pytest.raises(ValueError, match="the table has column .x."):
            read()
    assert calls == {}


def test_freshness_pins_newer_version(calls: collections.Counter[str]) -> None:
    source = _source("plain")
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    calls.clear()
    assert source.check_for_new_data()
    assert calls == {"lookup": 1, "open_schemas": 1, "schema": 1}
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2, 3]


def test_the_connector_getters_answer_as_the_handle_does(
    calls: collections.Counter[str],
) -> None:
    with SpiralDBKeyedConnector(project_id=_PROJECT) as connector:
        table = connector.lookup_table("t")
        # The key columns in the table's key order.
        assert connector.get_pk_columns("t") == table.key_columns == _ARRANGED["keys"]
        assert connector.get_spiral_table_id("t") == table.table_id
        assert connector.get_arrow_schema("t").equals(
            table.arrow_schema(), check_metadata=True
        )
        # SpiralDB stores a table's columns in its own order, whatever the order written:
        # the key columns in key order, then the value columns by name (ITL-1367; the
        # fake models it since main 4d192bfc).
        keys = _ARRANGED["keys"]
        values = sorted(name for name in _ARRANGED["layout"] if name not in keys)
        assert table.arrow_schema().names == [*keys, *values]
        assert connector.get_table_version("t") == table.version()


@pytest.mark.parametrize("role", sorted(ROLES))
def test_the_arrangements_give_the_same_rows_and_pipeline_hash(
    tmp_path: Path, role: str
) -> None:
    """Two tables holding the same rows in the two arrangements: the same rows and the
    same pipeline hash (a schema, in no column order); different content hashes, since
    they are two tables (two table ids) and the key order is part of a row's record id."""
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        sources = {}
        for name, (keys, layout) in ARRANGEMENTS.items():
            table = project.create_table(f"default.{name}", key_schema=_keys(keys))
            table.write(_rows(layout, [0, 1, 2]))
            table.record(_schema(layout))
            sources[name] = SpiralDBTableSource(
                project_id=_PROJECT, table_name=name, tag_only_columns=ROLES[role]
            )
        first, second = sources.values()
        for source in (first, second):
            sync, async_ = _sync_and_async_rows(source)
            assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])
        assert first.pipeline_hash() == second.pipeline_hash()
        assert first.content_hash() != second.content_hash()


def test_has_newer_version_tells_staleness_without_moving_anything(
    calls: collections.Counter[str],
) -> None:
    """ITL-1774: ``has_newer_version`` makes one lookup, reads no row and moves
    nothing; ``check_for_new_data`` moves the pin, after which it reports current."""
    source = _source("plain")
    pinned = source.pinned_version
    assert pinned is not None
    calls.clear()
    assert source.has_newer_version() is False
    assert calls == {"lookup": 1}

    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    modified = source.last_modified
    calls.clear()
    assert source.has_newer_version() is True
    assert calls == {"lookup": 1}
    # Nothing moved: the pin, the modified time and what a read returns.
    assert source.pinned_version == pinned
    assert source.last_modified == modified
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2]

    assert source.check_for_new_data() is True
    assert source.pinned_version is not None and source.pinned_version > pinned
    assert source.has_newer_version() is False
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2, 3]


def test_a_given_version_never_moves_but_reports_a_newer_one(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain", asof=1)
    assert source.pinned_version == 1
    assert source.has_newer_version() is False
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    assert source.has_newer_version() is True
    assert source.check_for_new_data() is False
    assert source.pinned_version == 1


def test_has_newer_version_refuses_a_replaced_table(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain")
    _replace_the_table()
    with pytest.raises(ValueError, match="dropped and created again"):
        source.has_newer_version()
    # A query, not a check: a read still scans the pinned snapshot (which the fake
    # removed with the dropped table), rather than raising the check's refusal.
    with pytest.raises(Exception) as raised:  # noqa: B017  # the store's own error
        source.as_table()
    assert "dropped and created again" not in str(raised.value)


def test_head_and_the_preview_never_ask_for_a_newer_version(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain")
    calls.clear()
    source.head(1)
    source._repr_html_()  # pyright: ignore[reportPrivateUsage]  # the notebook preview
    assert "lookup" not in calls


def test_a_check_of_a_given_version_reads_its_record_again_without_moving(
    calls: collections.Counter[str],
) -> None:
    """CodeRabbit on #675: a source built with ``asof`` reads its own version's schema
    record again at each check (reads reuse the build's), refuses on a record that
    cannot be read, and never moves its pin."""
    source = _source("plain", asof=1)
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    calls.clear()
    assert source.check_for_new_data() is False
    assert source.pinned_version == 1
    assert calls["lookup"] == 1 and calls["read_schemas"] == 0
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2]

    changed = pa.schema(
        [
            _FIELDS[n].with_nullable(True) if n == "x" else _FIELDS[n]
            for n in _ARRANGED["layout"]
        ]
    )
    table.record(changed)
    with pytest.raises(ValueError, match="the table has column .x."):
        source.check_for_new_data()
    calls.clear()
    for read in _bare_reads(source).values():
        with pytest.raises(ValueError, match="the table has column .x."):
            read()
    assert calls == {}
    assert source.pinned_version == 1


def test_a_check_of_a_given_version_refuses_a_replaced_table(
    calls: collections.Counter[str],
) -> None:
    source = _source("plain", asof=1)
    _replace_the_table()
    with pytest.raises(ValueError, match="dropped and created again"):
        source.check_for_new_data()
    calls.clear()
    with pytest.raises(ValueError, match="dropped and created again"):
        source.as_table()
    assert calls == {}


@pytest.mark.parametrize("asof", [None, 1])
def test_a_missing_table_found_by_a_check_is_refused_by_every_read(
    calls: collections.Counter[str], asof: int | None
) -> None:
    """CodeRabbit on #675: a table dropped (and not created again) is refused by the
    check and then by every read, before scanning."""
    source = _source("plain", asof=asof)
    fake_spiral_sdk.ExternalProject(_PROJECT).drop_table("default.t")
    with pytest.raises(ValueError, match="not found"):
        source.check_for_new_data()
    calls.clear()
    for read in _bare_reads(source).values():
        with pytest.raises(ValueError, match="not found"):
            read()
    assert calls == {}


def test_checks_of_one_source_run_one_at_a_time(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """CodeRabbit on #675: overlapping checks of one source are serialized, so the
    refusal reads always hold the verdict of the check that finished last."""
    source = _source("plain")
    inside = 0
    most = 0
    guard = threading.Lock()
    original = SpiralDBTableSource._check_table  # pyright: ignore[reportPrivateUsage]  # the serialized step

    def slow(self: SpiralDBTableSource) -> bool:
        nonlocal inside, most
        with guard:
            inside += 1
            most = max(most, inside)
        time.sleep(0.05)
        try:
            return original(self)
        finally:
            with guard:
                inside -= 1

    monkeypatch.setattr(SpiralDBTableSource, "_check_table", slow)
    threads = [threading.Thread(target=source.check_for_new_data) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert most == 1


@pytest.mark.parametrize("reserved", ["_tag_source_id::x", "_extra"])
def test_a_check_refusing_a_reserved_column_is_held_by_every_read(
    calls: collections.Counter[str], reserved: str
) -> None:
    """A check that refuses a newly added reserved column also blocks later reads."""
    source = _source("plain")
    layout = _ARRANGED["layout"]
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    widened = _rows(layout, [0, 1, 2]).append_column(
        pa.field(reserved, pa.large_string()), pa.array(["r"] * 3, pa.large_string())
    )
    table.write(widened)
    table.record(widened.schema)
    with pytest.raises(InputValidationError, match="reserved for Orcapod") as refusal:
        source.check_for_new_data()
    calls.clear()
    for read in _bare_reads(source).values():
        with pytest.raises(InputValidationError, match="reserved for Orcapod") as held:
            read()
        assert held.value is refusal.value
    assert calls == {}


def test_a_given_older_version_is_prepared_at_build(
    calls: collections.Counter[str],
) -> None:
    """CodeRabbit on #675: a source built with an ``asof`` older than the table's
    latest version prepares that version's schema and schema record at build, so its
    first read makes no metadata read (ITL-1774)."""
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.t")
    table.write(_rows(_ARRANGED["layout"], [3]))
    source = _source("plain", asof=1)
    calls.clear()
    keys = sorted(cast("list[int]", source.as_table()["k"].to_pylist()))
    assert keys == [0, 1, 2]
    assert "schema" not in calls and "read_schemas" not in calls
    assert "open_schemas" not in calls and "lookup" not in calls


# ----------------------------------------------- one client and schema table per process
# ITL-1457: the sources of one process that use one service address and sign-in share an
# SDK client, and the rows of a dataset's schema table are read once per snapshot of it.


def _sdk_client(source: SpiralDBTableSource) -> object:
    return source._connector()._client  # pyright: ignore[reportPrivateUsage]  # the test is about it


@pytest.mark.parametrize("role", sorted(ROLES))
def test_a_second_source_signs_in_and_reads_the_schema_table_no_more(
    calls: collections.Counter[str], role: str
) -> None:
    first = _source(role)
    calls.clear()
    second = _source(role, record_id_columns=["k", "subject"])
    # One snapshot check of the schema table remains: its open.
    assert calls == {"lookup": 1, "schema": 1, "open_schemas": 1}
    assert _sdk_client(first) is _sdk_client(second)
    for source in (first, second):
        sync, async_ = _sync_and_async_rows(source)
        assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])
    # Closing one source leaves the other's client and reads as they were.
    first.close()
    assert sorted(cast("list[int]", second.as_table()["k"].to_pylist())) == [0, 1, 2]


def test_a_new_snapshot_of_the_schema_table_is_read_again(
    calls: collections.Counter[str],
) -> None:
    first = _source("plain")
    layout = _ARRANGED["layout"]
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    other = project.create_table("default.u", key_schema=_keys(["k"]))
    other.write(_rows(layout, [5]))
    other.record(_schema(layout))
    calls.clear()
    second = SpiralDBTableSource(
        project_id=_PROJECT, table_name="u", tag_only_columns=True
    )
    # The schema table moved: its rows are read again, never served from the older one.
    assert calls == {"lookup": 1, "schema": 1, "open_schemas": 1, "read_schemas": 1}
    assert second.as_table()["k"].to_pylist() == [5]
    assert first.check_for_new_data() is False


def test_a_damaged_schema_table_is_refused_after_rows_were_kept(
    calls: collections.Counter[str],
) -> None:
    _source("plain")
    layout = _ARRANGED["layout"]
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    other = project.create_table("default.u", key_schema=_keys(["k"]))
    other.write(_rows(layout, [5]))
    # An interrupted migration: rows without a marker that fits them.
    fake_spiral_sdk.migrate(_PROJECT, {"u": _schema(layout)}, complete=False)
    for _ in range(2):
        with pytest.raises(ValueError, match="does not fit its completion marker"):
            _source("plain")


def test_a_changed_environment_signs_in_again(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _source("plain")
    monkeypatch.setenv("SPIRAL_TOKEN_TEST_ONLY", "another-account")
    calls.clear()
    second = _source("plain")
    assert calls["client"] == 1
    assert _sdk_client(first) is not _sdk_client(second)


def test_a_client_whose_call_failed_is_given_to_no_new_source(
    calls: collections.Counter[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _source("plain")
    original = fake_spiral_sdk.FakeClient.keyed_table

    def failing(*args: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportExplicitAny]
        raise RuntimeError("status 503")

    monkeypatch.setattr(fake_spiral_sdk.FakeClient, "keyed_table", failing)
    with pytest.raises(RuntimeError, match="status 503"):
        first.check_for_new_data()
    monkeypatch.setattr(fake_spiral_sdk.FakeClient, "keyed_table", original)
    calls.clear()
    second = _source("plain")
    assert calls["client"] == 1
    assert _sdk_client(first) is not _sdk_client(second)
    assert sorted(cast("list[int]", second.as_table()["k"].to_pylist())) == [0, 1, 2]


def test_the_client_goes_with_the_last_source_that_uses_it(
    calls: collections.Counter[str],
) -> None:
    first, second = _source("plain"), _source("plain")
    client = weakref.ref(_sdk_client(first))
    first.close()
    gc.collect()
    assert client() is not None
    second.close()
    gc.collect()
    assert client() is None
    calls.clear()
    _source("plain")
    assert calls["client"] == 1


def test_sources_built_in_threads_share_one_client_and_read_alike(
    calls: collections.Counter[str],
) -> None:
    anchor = _source("plain")  # holds the client, so the threads find it
    built: list[SpiralDBTableSource] = []
    errors: list[BaseException] = []
    start = threading.Barrier(6)

    def build() -> None:
        try:
            start.wait()
            built.append(_source("data_tags"))
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    calls.clear()
    threads = [threading.Thread(target=build) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == [] and len(built) == 6
    assert calls["client"] == 0 and calls["read_schemas"] == 0
    assert {id(_sdk_client(s)) for s in built} == {id(_sdk_client(anchor))}
    for source in built:
        sync, async_ = _sync_and_async_rows(source)
        assert sorted(sync) == sorted(async_) == _expected_rows([0, 1, 2])


def test_a_forked_child_keeps_no_client_or_rows_of_its_parent(
    calls: collections.Counter[str],
) -> None:
    """The fork hook itself (``os.register_at_fork``): the child starts empty.

    The test starts from empty registries of its own, so clients that earlier tests
    in the process still hold do not count (the registries are restored after)."""
    before = (
        connector_module._clients,  # pyright: ignore[reportPrivateUsage]
        connector_module._kept_rows,  # pyright: ignore[reportPrivateUsage]
        connector_module._registry_lock,  # pyright: ignore[reportPrivateUsage]
    )
    connector_module._forget_in_child()  # pyright: ignore[reportPrivateUsage]
    try:
        source = _source("plain")
        assert len(connector_module._clients) == 1  # pyright: ignore[reportPrivateUsage]
        assert connector_module._kept_rows  # pyright: ignore[reportPrivateUsage]
        clients, kept = connector_module._clients, connector_module._kept_rows  # pyright: ignore[reportPrivateUsage]
        lock = connector_module._registry_lock  # pyright: ignore[reportPrivateUsage]
        try:
            connector_module._forget_in_child()  # pyright: ignore[reportPrivateUsage]
            assert len(connector_module._clients) == 0  # pyright: ignore[reportPrivateUsage]
            assert connector_module._kept_rows == {}  # pyright: ignore[reportPrivateUsage]
            calls.clear()
            _source("plain")
            assert calls["client"] == 1 and calls["read_schemas"] == 1
        finally:
            connector_module._clients = clients  # pyright: ignore[reportPrivateUsage]
            connector_module._kept_rows = kept  # pyright: ignore[reportPrivateUsage]
            connector_module._registry_lock = lock  # pyright: ignore[reportPrivateUsage]
        assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [
            0,
            1,
            2,
        ]
    finally:
        (
            connector_module._clients,  # pyright: ignore[reportPrivateUsage]
            connector_module._kept_rows,  # pyright: ignore[reportPrivateUsage]
            connector_module._registry_lock,  # pyright: ignore[reportPrivateUsage]
        ) = before
