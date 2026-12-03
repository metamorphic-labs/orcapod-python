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

from orcapod.databases import ConnectorArrowDatabase, spiraldb_connector
from orcapod.databases.spiraldb_tables import SpiralDBTables, WriterLease
from orcapod.databases.spiraldb_write_scope import database_writes
from orcapod.databases.store_table_names import is_spiral_lease_table_name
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


@dataclass(frozen=True)
class Call:
    """One SDK call on a database table (not a lease generation).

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
    return table._table["name"]  # pyright: ignore[reportPrivateUsage]


@pytest.fixture
def sdk_calls(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[Call]]:
    """Record every SDK call on a database table, in order."""
    calls: list[Call] = []

    def record(cls: Any, method: str, kind: str, table_of: Any) -> None:  # pyright: ignore[reportExplicitAny]
        original = getattr(cls, method)

        def recorded(self: Any, *args: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportExplicitAny]
            try:
                result = original(self, *args, **kwargs)
            except Exception:
                name = table_of(self, args, None)
                if not is_spiral_lease_table_name(name):
                    calls.append(Call(kind, name, ok=False))
                raise
            name = table_of(self, args, result)
            if not is_spiral_lease_table_name(name):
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
        columns = args[0] if args else kwargs.get("columns")
        if not is_spiral_lease_table_name(_name(table)):
            kind = (
                "one-row read"
                if kwargs.get("limit") is not None
                else "full read"
                if columns is None
                else "key read"
            )
            calls.append(Call(kind, _name(table)))
        return scan(table, *args, **kwargs)

    monkeypatch.setattr(fake.FakeKeyedTable, "scan", scanned)
    listing = spiraldb_connector._list_keyed_tables  # pyright: ignore[reportPrivateUsage]

    def listed(client: Any, project: str, dataset: str) -> dict[str, str]:  # pyright: ignore[reportExplicitAny]
        calls.append(Call("listing", ""))
        return listing(client, project, dataset)

    monkeypatch.setattr(spiraldb_connector, "_list_keyed_tables", listed)
    yield calls


def _counts(calls: list[Call]) -> Counter[str]:
    return Counter(c.kind if c.ok else f"{c.kind} (failed)" for c in calls)


def _first_run(entry: str, calls: list[Call], rows: int = 3) -> None:
    _ = _run(_job(_database(), table=_rows(rows)), entry)
    calls.clear()


# ── item 2: names the run's listing shows absent ─────────────────────────────


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_first_run_opens_no_name_its_listing_shows_absent(
    entry: str, sdk_calls: list[Call]
) -> None:
    """After the run lists its dataset, a name the listing does not show is never
    opened: it is created at once (exclusive create), and judged absent until then.
    Before ITL-1899 the first run failed 28 opens by name on the fake, one or more
    per computed row and table."""
    _ = _run(_job(_database(), table=_rows(3)), entry)
    listed = next(i for i, c in enumerate(sdk_calls) if c.kind == "listing")
    after = sdk_calls[listed:]
    assert [c for c in after if c.kind == "open by name"] == []
    # Before the listing: the cached source's first check of its table.
    before = [c for c in sdk_calls[:listed] if c.kind == "open by name"]
    assert all(not c.ok for c in before) and len(before) <= 2
    assert _counts(sdk_calls)["create"] == 5


@pytest.mark.usefixtures("root")
def test_a_table_the_run_creates_is_found_after_its_listing_showed_it_absent() -> None:
    """The run's listing is updated as the run creates a table: a later lookup of the
    name finds it, through any connector of the run."""
    db, other = _database(), _database()
    path = ("fn", "rdb_v1")
    with database_writes([db, other], owner="test"):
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


@pytest.mark.usefixtures("root")
def test_kept_rows_are_what_a_fresh_read_gives() -> None:
    """Rows kept by a read under the lease are what a read of the service gives, also
    after another connector of the run appends to the table: an append drops them."""
    db, other = _database(), _database()
    path = ("fn", "rdb_v1")

    def rows(*ids: str) -> pa.Table:
        return pa.table(
            {
                "__record_id": pa.array([i.encode() for i in ids], pa.large_binary()),
                "x": pa.array(range(len(ids)), pa.int64()),
                "__data_context": ["std:v1:default"] * len(ids),
            }
        )

    def fresh() -> list[bytes]:
        read = ConnectorArrowDatabase(
            spiraldb_connector.SpiralDBConnector("p", "d", writable=True)
        ).get_all_records(path, record_id_column="__record_id")
        assert read is not None
        return sorted(cast("list[bytes]", read.column("__record_id").to_pylist()))

    def kept(database: ConnectorArrowDatabase) -> list[bytes]:
        read = database.get_all_records(path, record_id_column="__record_id")
        assert read is not None
        return sorted(cast("list[bytes]", read.column("__record_id").to_pylist()))

    with database_writes([db, other], owner="test"):
        db.add_records(path, rows("a"), record_id_column="__record_id", flush=True)
        assert kept(db) == kept(other) == fresh() == [b"a"]
        other.add_records(path, rows("b"), record_id_column="__record_id", flush=True)
        assert kept(db) == kept(other) == fresh() == [b"a", b"b"]
        db.add_records(path, rows("c"), record_id_column="__record_id", flush=True)
        assert kept(other) == kept(db) == fresh() == [b"a", b"b", b"c"]


@pytest.mark.usefixtures("root")
def test_rows_read_from_a_snapshot_older_than_an_append_are_not_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read whose snapshot was opened before an append of the run committed keeps
    nothing: the next read reads the table again."""
    db = _database()
    path = ("fn", "rdb_v1")
    first = pa.table(
        {
            "__record_id": pa.array([b"a"], pa.large_binary()),
            "x": pa.array([1], pa.int64()),
            "__data_context": ["std:v1:default"],
        }
    )
    with database_writes([db], owner="test"):
        db.add_records(path, first, record_id_column="__record_id", flush=True)
        tables = db._spiral  # pyright: ignore[reportPrivateUsage]
        assert isinstance(tables, SpiralDBTables)
        lease = tables._lease_check  # pyright: ignore[reportPrivateUsage]
        assert isinstance(lease, WriterLease)
        lease.rows_by_table.clear()
        name = tables.table_name(path)
        with tables.operation():
            _ = tables.has_table(name)
            lease.commits += 2  # an append of the run committed meanwhile
            assert len(list(tables.scan(name))) == 1
        assert lease.rows_by_table == {}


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
    assert (
        counts["open by id"] <= {"new row": 10, "held rerun": 5, "REPLAY": 4}[scenario]
    )
    assert counts["key read"] <= 2


@pytest.mark.usefixtures("root")
def test_what_a_run_read_is_forgotten_when_its_lease_ends() -> None:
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
    with database_writes([db], owner="test"):
        db.add_records(path, rows, record_id_column="__record_id", flush=True)
        _ = db.list_table_paths(("fn",))
        _ = db.get_all_records(path)
        lease = tables._lease_check  # pyright: ignore[reportPrivateUsage]
        assert isinstance(lease, WriterLease)
        assert lease.rows_by_table and lease.found_by_id and lease.catalog
    assert tables._lease_check is None  # pyright: ignore[reportPrivateUsage]
    assert not lease.rows_by_table and not lease.found_by_id
    assert not lease.keys_by_table and not lease.ids_by_name
    assert lease.catalog is None
