"""The SDK calls a job run makes on a writable SpiralDB database (ITL-1899).

On the fake (``fake_spiral_sdk``): every call the run makes is recorded, and the calls
the run already has the answer to are not made. The counts in the comments are those of
the same run before ITL-1899.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.databases import (
    ConnectorArrowDatabase,
)
from orcapod.databases.spiraldb_keyed import (
    connector as spiraldb_connector,
)
from orcapod.databases.spiraldb_keyed import (
    identity as spiral_database_identity,
)
from orcapod.databases.spiraldb_keyed.tables import RunState, SpiralDBTables
from orcapod.databases.write_lock import NoWriteLock
from orcapod.databases.spiraldb_keyed.write_scope import database_writes
from orcapod.types import CacheMode
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_databases.test_spiraldb_writable_runs import (
    ENTRIES,
    _database,  # pyright: ignore[reportPrivateUsage]
    _job,  # pyright: ignore[reportPrivateUsage]
    _rows,  # pyright: ignore[reportPrivateUsage]
    _run,  # pyright: ignore[reportPrivateUsage]
    root,  # noqa: F401  # pyright: ignore[reportUnusedImport]  # the fixture
)

pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
    pytest.mark.filterwarnings(
        "ignore::orcapod.core.data_tags.DataTagMaterializationWarning"
    ),
]


class _SharedLock(NoWriteLock):
    """A shared ``WriteLock`` for the tests: a type other than ``NoWriteLock``."""


@dataclass(frozen=True)
class Call:
    """One SDK call on a database table.

    Attributes:
        kind: What it did: ``open by name``, ``open by id``, ``create``,
            ``metadata read``, ``metadata write``, ``key schema read``, ``full read``,
            ``key read``, ``one-row read``, ``append`` or ``listing``.
        table: The table's name (``""`` for a listing).
        ok: Whether it succeeded.
    """

    kind: str
    table: str
    ok: bool = True


def _name(table: fake.FakeKeyedTable) -> str:
    """Return the name of a fake table from its listing record."""
    return table._table["name"]  # pyright: ignore[reportPrivateUsage]


@pytest.fixture
def sdk_calls(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[Call]]:
    """Record every SDK call on a database table, in order."""
    calls: list[Call] = []

    def record(cls: Any, method: str, kind: str, table_of: Any) -> None:  # pyright: ignore[reportExplicitAny]
        """Wrap an SDK method to record its successes and failures."""
        original = getattr(cls, method)

        def recorded(self: Any, *args: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportExplicitAny]
            """Record the call and its outcome, then return or raise as usual."""
            try:
                result = original(self, *args, **kwargs)
            except Exception:
                name = table_of(self, args, None)
                calls.append(Call(kind, name, ok=False))
                raise
            name = table_of(self, args, result)
            calls.append(Call(kind, name))
            return result

        monkeypatch.setattr(cls, method, recorded)

    record(fake.FakeClient, "keyed_table", "open by name", lambda s, a, r: a[2])
    record(
        fake.FakeClient,
        "keyed_table_by_id",
        "open by id",
        lambda s, a, r: "" if r is None else _name(r),
    )
    record(fake.FakeProject, "create_keyed_table", "create", lambda s, a, r: a[1])
    record(
        fake.FakeKeyedTable, "get_metadata", "metadata read", lambda s, a, r: _name(s)
    )
    record(
        fake.FakeKeyedTable, "set_metadata", "metadata write", lambda s, a, r: _name(s)
    )
    record(fake.FakeKeyedTable, "schema", "key schema read", lambda s, a, r: _name(s))
    record(fake.FakeKeyedTable, "append", "append", lambda s, a, r: _name(s))
    scan = fake.FakeKeyedTable.scan

    def scanned(
        table: fake.FakeKeyedTable,
        *args: Any,
        **kwargs: Any,  # pyright: ignore[reportExplicitAny]
    ) -> Any:  # pyright: ignore[reportExplicitAny]
        """Record a whole-table, projected key, or one-row scan."""
        columns = args[0] if args else kwargs.get("columns")
        kind = (
            "one-row read"
            if kwargs.get("limit") is not None
            else "full read"
            if columns is None
            else "key read"
        )
        try:
            result = scan(table, *args, **kwargs)
        except Exception:
            calls.append(Call(kind, _name(table), ok=False))
            raise
        calls.append(Call(kind, _name(table)))
        return result

    monkeypatch.setattr(fake.FakeKeyedTable, "scan", scanned)
    # Every listing of a dataset: the scope's catalog.
    listing = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]

    def listed(client: Any, project: str, dataset: str) -> dict[str, str]:  # pyright: ignore[reportExplicitAny]
        """Record the outcome of a dataset listing."""
        try:
            result = listing(client, project, dataset)
        except Exception:
            calls.append(Call("listing", "", ok=False))
            raise
        calls.append(Call("listing", ""))
        return result

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", listed)
    yield calls


def _counts(calls: list[Call]) -> Counter[str]:
    """Count the successful and failed calls of each kind separately."""
    return Counter(c.kind if c.ok else f"{c.kind} (failed)" for c in calls)


def _first_run(entry: str, calls: list[Call], rows: int = 3) -> None:
    """Seed the dataset and discard the SDK calls made during seeding."""
    _ = _run(_job(_database(), table=_rows(rows)), entry)
    calls.clear()


@pytest.mark.usefixtures("root")
def test_sdk_call_profile_records_a_failed_scan(sdk_calls: list[Call]) -> None:
    db = _database()
    path = ("fn", "rdb_v1")
    db.add_records(path, _key_rows("a"), record_id_column="__record_id", flush=True)
    table = fake.FakeClient().keyed_table(
        "p", "d", spiral_database_identity.spiral_table_name(path)
    )
    sdk_calls.clear()
    with pytest.raises(KeyError, match="missing"):
        _ = table.scan(["missing"])
    assert _counts(sdk_calls) == {"key read (failed)": 1}


@pytest.mark.usefixtures("root")
def test_sdk_call_profile_records_a_failed_listing_and_fallback(
    sdk_calls: list[Call], monkeypatch: pytest.MonkeyPatch
) -> None:
    _first_run("sync", sdk_calls)
    get_json = spiraldb_connector._http_get_json  # pyright: ignore[reportPrivateUsage]

    def fail_once(url: str, token: str | None) -> dict[str, Any]:
        """Fail the implicit catalog listing and allow later explicit listings."""
        monkeypatch.setattr(spiraldb_connector, "_http_get_json", get_json)
        raise TimeoutError("listing timed out")

    monkeypatch.setattr(spiraldb_connector, "_http_get_json", fail_once)
    assert _run(_job(_database(), table=_rows(4)), "sync").ok
    assert sdk_calls[0] == Call("listing", "", ok=False)
    assert _counts(sdk_calls)["open by name"] > 0


# ── item 2: names the run's listing shows absent ─────────────────────────────


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_first_run_opens_no_name_its_listing_shows_absent(
    entry: str, sdk_calls: list[Call]
) -> None:
    """The run lists its dataset once, at first use,
    and never opens a name that listing does not show: it is created at once
    (exclusive create), and judged absent until then. Before ITL-1899 the first run
    failed 28 opens by name on the fake, one or more per computed row and table."""
    _ = _run(_job(_database(), table=_rows(3)), entry)
    assert sdk_calls[0].kind == "listing"
    # The node route runs two nodes separately, with a scope per run.
    assert _counts(sdk_calls)["listing"] == (2 if entry == "node run" else 1)
    assert [c for c in sdk_calls if c.kind == "open by name"] == []
    assert _counts(sdk_calls)["create"] == 5


@pytest.mark.usefixtures("root")
def test_a_table_the_run_creates_is_found_after_its_listing_showed_it_absent() -> None:
    """The run's listing is updated as the run creates a table: a later lookup of the
    name finds it, through any connector of the run."""
    db, other = _database(), _database()
    path = ("fn", "rdb_v1")
    with database_writes([db, other]):
        assert db.list_table_paths(("fn",)) == []
        assert not other.table_exists(path)
        db.add_records(
            path,
            pa.table(
                {
                    "__record_id": pa.array([b"r0"], pa.large_binary()),
                    "x": pa.array([1], pa.int64()),
                    "__data_context": ["std:v1:default"],
                }
            ),
            record_id_column="__record_id",
            flush=True,
        )
        assert other.table_exists(path)
        assert other.list_table_paths(("fn",)) == [path]


# ── item 3: a table read whole once per batch of writes ──────────────────────


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_new_rows_read_each_table_whole_once_per_batch_of_writes(
    entry: str, sdk_calls: list[Call]
) -> None:
    """Three new rows: every lookup of a row reads the run's kept rows, not the table
    (10 whole reads before ITL-1899, two per computed row, growing with the rows).
    A table is read again only after an append to it."""
    _first_run(entry, sdk_calls, rows=1)
    _ = _run(_job(_database(), table=_rows(4)), entry)
    reads = Counter(c.table for c in sdk_calls if c.kind == "full read")
    assert sum(reads.values()) == 4
    # The cached source's table is read before and after its new rows are appended;
    # every other table once.
    assert sorted(reads.values()) == [1, 1, 2]


def _key_rows(*ids: str) -> pa.Table:
    """Make one database row for each synthetic ID."""
    return pa.table(
        {
            "__record_id": pa.array([i.encode() for i in ids], pa.large_binary()),
            "x": pa.array(range(len(ids)), pa.int64()),
            "__data_context": ["std:v1:default"] * len(ids),
        }
    )


@pytest.mark.usefixtures("root")
def test_kept_rows_are_what_a_fresh_read_gives() -> None:
    """Rows kept by a read in the scope are what a read of the service gives, also
    after another connector of the run appends to the table: an append drops them."""
    db, other = _database(), _database()
    path = ("fn", "rdb_v1")

    def fresh() -> list[bytes]:
        """Read IDs from the service through a connector outside the scope."""
        read = ConnectorArrowDatabase(
            spiraldb_connector.SpiralDBKeyedConnector("p", "d", writable=True)
        ).get_all_records(path, record_id_column="__record_id")
        assert read is not None
        return sorted(cast("list[bytes]", read.column("__record_id").to_pylist()))

    def kept(database: ConnectorArrowDatabase) -> list[bytes]:
        """Read IDs through a scoped connector that can reuse the kept rows."""
        read = database.get_all_records(path, record_id_column="__record_id")
        assert read is not None
        return sorted(cast("list[bytes]", read.column("__record_id").to_pylist()))

    with database_writes([db, other]):
        db.add_records(path, _key_rows("a"), record_id_column="__record_id", flush=True)
        assert kept(db) == kept(other) == fresh() == [b"a"]
        other.add_records(
            path, _key_rows("b"), record_id_column="__record_id", flush=True
        )
        assert kept(db) == kept(other) == fresh() == [b"a", b"b"]
        db.add_records(path, _key_rows("c"), record_id_column="__record_id", flush=True)
        assert kept(other) == kept(db) == fresh() == [b"a", b"b", b"c"]


@pytest.mark.usefixtures("root")
def test_rows_read_from_a_snapshot_older_than_an_append_are_not_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read whose snapshot was opened before an append of the run committed keeps
    nothing: the next read reads the table again."""
    db, other = _database(), _database()
    path = ("fn", "rdb_v1")
    db.add_records(path, _key_rows("a"), record_id_column="__record_id", flush=True)
    scan = fake.FakeKeyedTable.scan

    def scan_then_append(
        table: fake.FakeKeyedTable, columns: list[str] | None = None, **kwargs: Any
    ) -> fake.FakeScan:
        """Hold the first whole scan at its original version while the peer appends."""
        old = scan(table, columns, **kwargs)
        if columns is None and kwargs.get("limit") is None:
            monkeypatch.setattr(fake.FakeKeyedTable, "scan", scan)
            other.add_records(
                path, _key_rows("b"), record_id_column="__record_id", flush=True
            )
        return old

    with database_writes([db, other]):
        tables = db._spiral  # pyright: ignore[reportPrivateUsage]
        assert isinstance(tables, SpiralDBTables)
        state = tables._run_state  # pyright: ignore[reportPrivateUsage]
        assert isinstance(state, RunState)
        monkeypatch.setattr(fake.FakeKeyedTable, "scan", scan_then_append)
        old = db.get_all_records(path, record_id_column="__record_id")
        assert old is not None and old["__record_id"].to_pylist() == [b"a"]
        assert state.rows_by_table == {}
        current = db.get_all_records(path, record_id_column="__record_id")
        assert current is not None
        assert sorted(cast("list[bytes]", current["__record_id"].to_pylist())) == [
            b"a",
            b"b",
        ]


@pytest.mark.usefixtures("root")
def test_rows_read_across_the_lock_acquisition_are_not_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A whole read opened before the scope acquired a shared write lock, and ended
    after it, keeps nothing: another process may have written meanwhile, and the
    next key check must see that write (review item on PR 771, ITL-2257)."""
    db = _database(write_lock=_SharedLock())
    path = ("fn", "rdb_v1")
    db.add_records(path, _key_rows("a"), record_id_column="__record_id", flush=True)
    # The stored form of key ``k``, written in another dataset to be appended to
    # this one as another process would, outside this process's scope.
    staging = _database("staging")
    staging.add_records(
        path, _key_rows("k"), record_id_column="__record_id", flush=True
    )
    staging_tables = staging._spiral  # pyright: ignore[reportPrivateUsage]
    assert isinstance(staging_tables, SpiralDBTables)
    name = staging_tables.table_name(path)
    stored_k = fake.FakeClient().keyed_table("p", "staging", name).scan().to_table()
    scan = fake.FakeKeyedTable.scan

    def write_in_another_process() -> None:
        """Commit key ``k`` from a writer outside this scope."""
        _ = fake.FakeClient().keyed_table("p", "d", name).append(stored_k)

    with database_writes([db]):
        tables = db._spiral  # pyright: ignore[reportPrivateUsage]
        assert isinstance(tables, SpiralDBTables)
        state = tables._run_state  # pyright: ignore[reportPrivateUsage]
        assert isinstance(state, RunState)

        def scan_across_the_acquisition(
            table: fake.FakeKeyedTable, columns: list[str] | None = None, **kwargs: Any
        ) -> fake.FakeScan:
            """Open the first whole scan, then let another writer commit and the
            scope acquire its lock (as another thread would) before it ends."""
            old = scan(table, columns, **kwargs)
            if columns is None and kwargs.get("limit") is None:
                monkeypatch.setattr(fake.FakeKeyedTable, "scan", scan)
                write_in_another_process()
                assert state.acquire_lock()
            return old

        monkeypatch.setattr(fake.FakeKeyedTable, "scan", scan_across_the_acquisition)
        old = db.get_all_records(path, record_id_column="__record_id")
        assert old is not None and old["__record_id"].to_pylist() == [b"a"]
        assert state.rows_by_table == {}
        assert tables.holds_record_id(tables.table_name(path), b"k") is True


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("empty_table", [False, True])
def test_key_checks_see_peer_appends_after_a_negative_judgment(
    empty_table: bool, sdk_calls: list[Call]
) -> None:
    db, peer = _database(), _database()
    path = ("fn", "rdb_v1")
    tables = db._spiral  # pyright: ignore[reportPrivateUsage]
    assert isinstance(tables, SpiralDBTables)
    name = tables.table_name(path)
    if empty_table:
        key = pa.field("__record_id", pa.large_binary(), nullable=False)
        _ = (
            fake.FakeClient()
            .project("p")
            .create_keyed_table("d", name, pa.schema([key]))
        )

    with database_writes([db, peer]), tables.operation():
        ids = [b"a", b"b", b"missing"]
        assert tables.existing_record_ids(name, ids) == set()
        sdk_calls.clear()
        assert tables.existing_record_ids(name, ids) == set()
        assert sdk_calls == []
        peer.add_records(
            path, _key_rows("a", "b"), record_id_column="__record_id", flush=True
        )
        sdk_calls.clear()
        assert tables.existing_record_ids(name, ids) == {b"a", b"b"}
        assert sdk_calls == []


@pytest.mark.usefixtures("root")
def test_key_refresh_after_a_lost_reply_preserves_other_table_judgments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db, peer = _database(), _database()
    left, right = ("left", "rdb_v1"), ("right", "rdb_v1")
    tables = db._spiral  # pyright: ignore[reportPrivateUsage]
    assert isinstance(tables, SpiralDBTables)
    left_name, right_name = tables.table_name(left), tables.table_name(right)
    append = fake.FakeKeyedTable.append

    def lose_reply(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        """Lose the reply after the fake service commits the new key."""
        _ = append(table, batch)
        raise fake.SpiralError("the reply was lost")

    with database_writes([db, peer]):
        with tables.operation():
            assert not tables.has_table(left_name)
            assert not tables.has_table(right_name)
            peer.add_records(
                right, _key_rows("b"), record_id_column="__record_id", flush=True
            )
            with monkeypatch.context() as patch:
                patch.setattr(fake.FakeKeyedTable, "append", lose_reply)
                with pytest.raises(Exception, match="the reply was lost"):
                    peer.add_records(
                        left, _key_rows("a"), record_id_column="__record_id", flush=True
                    )
            assert tables.existing_record_ids(left_name, [b"a"]) == {b"a"}
            assert not tables.has_table(right_name)
        assert tables.has_table(right_name)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("new_table", [False, True])
def test_the_first_key_lookup_indexes_keys_without_a_second_read(
    new_table: bool, sdk_calls: list[Call]
) -> None:
    """Kept rows and first appends supply keys without allocating an eager Python set."""
    db = _database()
    path = ("fn", "rdb_v1")
    if not new_table:
        db.add_records(path, _key_rows("a"), record_id_column="__record_id", flush=True)
    with database_writes([db]):
        tables = db._spiral  # pyright: ignore[reportPrivateUsage]
        assert isinstance(tables, SpiralDBTables)
        state = tables._run_state  # pyright: ignore[reportPrivateUsage]
        assert isinstance(state, RunState)
        if new_table:
            db.add_records(
                path, _key_rows("a"), record_id_column="__record_id", flush=True
            )
            (keys,) = state.keys_by_table.values()
            assert isinstance(keys, pa.ChunkedArray)
        else:
            assert db.get_all_records(path, record_id_column="__record_id") is not None
            assert state.rows_by_table and not state.keys_by_table
        name = tables.table_name(path)
        sdk_calls.clear()
        assert tables.holds_record_id(name, b"a") is True
        assert list(state.keys_by_table.values()) == [{b"a"}]
        assert not [
            c for c in sdk_calls if c.kind in {"full read", "key read", "one-row read"}
        ]
        db.add_records(path, _key_rows("b"), record_id_column="__record_id", flush=True)
        assert tables.holds_record_id(name, b"b") is True


# ── item 4: what the run already knows ───────────────────────────────────────


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_table_the_run_creates_is_not_read_back(
    entry: str, sdk_calls: list[Call]
) -> None:
    """A table this run's exclusive create made is used as the create returned it: no
    reopen, no metadata or key schema read, no one-row read (before ITL-1899: 5 of
    each on the fake)."""
    _ = _run(_job(_database(), table=_rows(3)), entry)
    counts = _counts(sdk_calls)
    for kind in ("metadata read", "key schema read", "one-row read", "open by name"):
        assert counts[kind] == 0, kind
    # The manifest, then the holds-rows marker after the first append.
    assert counts["metadata write"] == 10


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("scenario", ["new row", "held rerun", "REPLAY"])
def test_each_existing_table_is_identified_once_per_run(
    entry: str, scenario: str, sdk_calls: list[Call]
) -> None:
    """Each existing table is opened by name, and its key schema and metadata read,
    once per run, shared by the run's connectors and its listing (before ITL-1899:
    9 or 10 metadata reads for 5 tables, and 9 to 34 opens by id)."""
    _first_run(entry, sdk_calls, rows=1 if scenario == "new row" else 4)
    cache_mode = CacheMode.REPLAY if scenario == "REPLAY" else CacheMode.LOG
    _ = _run(_job(_database(), table=_rows(4), cache_mode=cache_mode), entry)
    counts = _counts(sdk_calls)
    tables = {c.table for c in sdk_calls if c.kind == "open by name"}
    assert len(tables) == counts["open by name"] == 5
    assert counts["key schema read"] == 5
    assert counts["metadata read"] == 5
    # Cold cache freshness checks make one additional projected source-table read.
    assert (
        counts["open by id"] <= {"new row": 11, "held rerun": 6, "REPLAY": 5}[scenario]
    )
    assert counts["key read"] <= 2


@pytest.mark.usefixtures("root")
def test_what_a_run_read_is_forgotten_when_its_scope_ends() -> None:
    """The run's shared reads (key index, listing, rows, records) end with the run."""
    db = _database()
    path = ("fn", "rdb_v1")
    rows = pa.table(
        {
            "__record_id": pa.array([b"a"], pa.large_binary()),
            "x": pa.array([1], pa.int64()),
            "__data_context": ["std:v1:default"],
        }
    )
    tables = db._spiral  # pyright: ignore[reportPrivateUsage]
    assert isinstance(tables, SpiralDBTables)
    with database_writes([db]):
        db.add_records(path, rows, record_id_column="__record_id", flush=True)
        _ = db.list_table_paths(("fn",))
        _ = db.get_all_records(path)
        state = tables._run_state  # pyright: ignore[reportPrivateUsage]
        assert isinstance(state, RunState)
        assert state.rows_by_table and state.found_by_id and state.catalog
    assert tables._run_state is None  # pyright: ignore[reportPrivateUsage]
    assert not state.rows_by_table and not state.found_by_id
    assert not state.keys_by_table and not state.ids_by_name
    assert state.catalog is None
