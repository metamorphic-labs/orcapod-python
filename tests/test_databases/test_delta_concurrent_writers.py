"""Two writers committing the same new record id store it once (ITL-1377, ITL-1384).

A ``DeltaTableDatabase`` decides which pending ids are new against the table version it
loads for a commit. Another writer can commit between that load and the commit. Every
commit to an existing table is therefore a MERGE, which Delta refuses when rows were
added after the load; the flush then loads the table again and retries. A create fails
when another writer created the table first, and is retried the same way.

The interleavings are deterministic: the other writer commits inside the first writer's
flush, after it loaded the table (``_snapshot_for_commit``) or before it creates the
table (``deltalake.write_deltalake``). Two processes are checked as well.
"""

from __future__ import annotations

import datetime
import decimal
import multiprocessing
import sys
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import patch

import deltalake
import pyarrow as pa
import pytest
from deltalake.exceptions import CommitFailedError

from orcapod.databases import DeltaTableDatabase
from orcapod.databases import delta_lake_databases
from orcapod.errors import InputValidationError

PATH = ("t",)

SchemaHandling = Literal["error", "merge", "coerce"]


BOUND = 4


@pytest.fixture(autouse=True)
def _no_wait_between_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The random wait before a retry only spaces attempts; tests skip it, and use a
    small bound so that reaching it takes a few commits."""
    monkeypatch.setattr(delta_lake_databases, "_sleep_before_retry", lambda _: None)
    monkeypatch.setattr(delta_lake_databases, "_COMMIT_ATTEMPTS", BOUND)


def _records(n: int, value: int, *, reordered: bool = False) -> pa.Table:
    """One row with record id ``bytes([n])``; ``reordered`` puts its columns in another order."""
    table = pa.table(
        {
            "rid": pa.array([bytes([n])], pa.large_binary()),
            "a": pa.array([value], pa.int64()),
            "z": pa.array([100 + n], pa.int64()),
        }
    )
    return table.select(["z", "rid", "a"]) if reordered else table


def _stored(root: Path) -> list[tuple[bytes, int]]:
    """Every stored ``(record id, a)``, read by a fresh database, sorted."""
    table = DeltaTableDatabase(root).get_all_records(PATH, record_id_column="rid")
    assert table is not None
    return sorted(
        zip(
            cast(list[bytes], table["rid"].to_pylist()),
            cast(list[int], table["a"].to_pylist()),
        )
    )


def _operations(root: Path) -> list[str]:
    """The table's commit operations, oldest first."""
    history = list(deltalake.DeltaTable(str(root / "t")).history())
    return [str(entry["operation"]) for entry in reversed(history)]


def _commit_after_load(
    one: DeltaTableDatabase, commit: Any, *, every_attempt: bool = False
) -> Any:
    """Patch ``one`` so ``commit()`` runs after ``one`` loads the table for a commit."""
    real = one._snapshot_for_commit
    done: list[bool] = []

    def interleaved(*args: Any) -> Any:
        loaded = real(*args)
        if every_attempt or not done:
            done.append(True)
            commit()
        return loaded

    return patch.object(one, "_snapshot_for_commit", side_effect=interleaved)


@pytest.mark.parametrize("flushed", [False, True], ids=["pending", "flushed"])
@pytest.mark.parametrize("reordered", [False, True], ids=["same-order", "other-order"])
@pytest.mark.parametrize("skip_duplicates", [True, False])
@pytest.mark.parametrize("schema_handling", ["error", "merge", "coerce"])
def test_an_id_another_writer_committed_meanwhile_is_stored_once(
    tmp_path: Path,
    schema_handling: SchemaHandling,
    skip_duplicates: bool,
    reordered: bool,
    flushed: bool,
) -> None:
    """The later writer retries, sees the id and leaves it: the first writer's row stays."""
    one, two = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    one.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)

    def other_writer() -> None:
        two.add_records(
            PATH,
            _records(2, 99, reordered=reordered),
            record_id_column="rid",
            skip_duplicates=skip_duplicates,
            schema_handling=schema_handling,
            flush=True,
        )

    with _commit_after_load(one, other_writer):
        one.add_records(
            PATH,
            _records(2, 20),
            record_id_column="rid",
            skip_duplicates=skip_duplicates,
            schema_handling=schema_handling,
            flush=flushed,
        )
        if not flushed:
            one.flush()

    assert _stored(tmp_path) == [(b"\x01", 10), (b"\x02", 99)]
    # The later writer's retry inserted nothing, so it committed nothing.
    assert _operations(tmp_path) == ["WRITE", "MERGE"]
    # Both handles answer from what is committed.
    for db in (one, two):
        row = db.get_record_by_id(PATH, b"\x02")
        assert row is not None and row["a"].to_pylist() == [99]


@pytest.mark.parametrize("reordered", [False, True], ids=["same-order", "other-order"])
def test_disjoint_ids_are_both_committed(tmp_path: Path, reordered: bool) -> None:
    """A conflict over another id is retried, and both rows are stored."""
    one, two = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    one.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)

    def other_writer() -> None:
        two.add_records(
            PATH,
            _records(3, 30, reordered=reordered),
            record_id_column="rid",
            flush=True,
        )

    with _commit_after_load(one, other_writer):
        one.add_records(PATH, _records(2, 20), record_id_column="rid", flush=True)

    assert _stored(tmp_path) == [(b"\x01", 10), (b"\x02", 20), (b"\x03", 30)]
    assert _operations(tmp_path) == ["WRITE", "MERGE", "MERGE"]
    row = one.get_record_by_id(PATH, b"\x03")
    assert row is not None and row["a"].to_pylist() == [30]


@pytest.mark.parametrize("same_id", [True, False], ids=["same-id", "other-id"])
def test_a_table_another_writer_created_meanwhile_keeps_its_rows(
    tmp_path: Path, same_id: bool
) -> None:
    """The later create fails and is retried as a MERGE; no committed row is lost (ITL-1384)."""
    one, two = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    real = deltalake.write_deltalake
    created: list[bool] = []

    def interleaved(*args: Any, **kwargs: Any) -> None:
        if not created:
            created.append(True)
            two.add_records(
                PATH,
                _records(1 if same_id else 2, 99),
                record_id_column="rid",
                flush=True,
            )
        real(*args, **kwargs)

    one.add_records(PATH, _records(1, 10), record_id_column="rid")
    with patch.object(deltalake, "write_deltalake", side_effect=interleaved):
        one.flush()

    if same_id:
        assert _stored(tmp_path) == [(b"\x01", 99)]
        assert _operations(tmp_path) == ["WRITE"]
    else:
        assert _stored(tmp_path) == [(b"\x01", 10), (b"\x02", 99)]
        assert _operations(tmp_path) == ["WRITE", "MERGE"]


def test_a_writer_that_keeps_losing_stops_after_the_bound(tmp_path: Path) -> None:
    """After ``_COMMIT_ATTEMPTS`` lost commits the flush raises main's error; rows stay queued."""
    one, two = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    one.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)
    others = iter(range(10, 10 + BOUND))

    def other_writer() -> None:
        two.add_records(
            PATH, _records(next(others), 0), record_id_column="rid", flush=True
        )

    one.add_records(PATH, _records(2, 20), record_id_column="rid")
    with _commit_after_load(one, other_writer, every_attempt=True) as loads:
        with pytest.raises(RuntimeError) as info:
            one.flush()
    assert isinstance(info.value.__cause__, CommitFailedError)
    assert loads.call_count == BOUND
    # The batch is still queued, and the next flush commits it.
    one.flush()
    stored = _stored(tmp_path)
    assert (b"\x02", 20) in stored
    assert len(stored) == 2 + BOUND


def test_a_writer_that_wins_after_losing_commits_within_the_bound(
    tmp_path: Path,
) -> None:
    """Losing every attempt but the last still commits."""
    one, two = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    one.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)
    losses = BOUND - 1
    others = iter(range(10, 10 + losses))

    def other_writer() -> None:
        other = next(others, None)
        if other is not None:
            two.add_records(
                PATH, _records(other, 0), record_id_column="rid", flush=True
            )

    one.add_records(PATH, _records(2, 20), record_id_column="rid")
    with _commit_after_load(one, other_writer, every_attempt=True) as loads:
        one.flush()
    assert loads.call_count == BOUND
    assert (b"\x02", 20) in _stored(tmp_path)


def _write_ids(root: str, start: Any, ids: list[int], value: int) -> None:
    """Commit each id in ``ids`` alone, once ``start`` lets every process go."""
    db = DeltaTableDatabase(root)
    start.wait()
    for n in ids:
        db.add_records(
            PATH,
            _records(n, value),
            record_id_column="rid",
            skip_duplicates=True,
            flush=True,
        )


@pytest.mark.skipif(sys.platform == "win32", reason="spawned writers on one table")
def test_writers_in_other_processes_store_each_id_once(tmp_path: Path) -> None:
    """Three processes commit the same ids one at a time: each id is stored once."""
    context = multiprocessing.get_context("spawn")
    start = context.Barrier(3)
    ids = list(range(1, 13))
    processes = [
        context.Process(target=_write_ids, args=(str(tmp_path), start, ids, value))
        for value in (1, 2, 3)
    ]
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join(timeout=120)
        assert [process.exitcode for process in processes] == [0, 0, 0]
    finally:
        # A worker still running after the timeout never outlives the test
        # (review of PR 511).
        for process in processes:
            if process.is_alive():
                process.terminate()
                process.join()
    stored = _stored(tmp_path)
    assert [rid for rid, _ in stored] == [bytes([n]) for n in ids]


def test_writers_creating_one_table_at_once_store_an_id_once(tmp_path: Path) -> None:
    """Four writers create the same table at the same moment, all with one id.

    deltalake 1.6 commits a create that lost the race on top of the winner's, as an
    append, unless the create is committed without retries; the losers then load the
    table and MERGE, which finds the id stored (ITL-1384, ITL-1377).
    """
    import threading

    for trial in range(10):
        root = tmp_path / str(trial)
        start = threading.Barrier(4)
        errors: list[BaseException] = []

        def write(value: int) -> None:
            # A writer that fails before the barrier reports it, and the barrier's
            # timeout lets the others report theirs (review of PR 511).
            try:
                db = DeltaTableDatabase(root)
                db.add_records(PATH, _records(1, value), record_id_column="rid")
                start.wait(timeout=60)
                db.flush()
            except BaseException as e:  # noqa: BLE001  # reported below
                errors.append(e)

        # Daemon threads: one stalled in ``flush`` fails the assertion below and
        # never keeps the test process alive (review of PR 511).
        threads = [
            threading.Thread(target=write, args=(v,), daemon=True) for v in range(4)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
        assert not any(thread.is_alive() for thread in threads)
        assert errors == []
        stored = _stored(root)
        assert [rid for rid, _ in stored] == [b"\x01"], trial


def test_a_batch_that_keeps_losing_withdraws_the_records_waiting_on_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The retry runs inside the pending-commit path (ITL-1412): a result batch that
    loses every attempt raises after the bound, keeps its rows queued (a lost commit
    is not permanent), and the records waiting on it are withdrawn, never published
    by a later commit of other rows."""
    from deltalake.exceptions import CommitFailedError

    db = DeltaTableDatabase(tmp_path)
    results, records = ("results",), ("records",)

    def row(rid: bytes) -> pa.Table:
        return pa.table({"rid": pa.array([rid], pa.large_binary()), "a": [1], "z": [1]})

    db.add_records(results, row(b"r1"), record_id_column="rid", flush=True)
    db.add_records(results, row(b"r2"), record_id_column="rid")
    dependency = db.pending_result(results, b"r2")
    assert dependency is not None
    with db.guard_record(records, b"p2", dependency):
        db.add_records(records, row(b"p2"), record_id_column="rid")

    def always_lose(*args: Any) -> Any:
        raise delta_lake_databases._LostCommitRace(CommitFailedError("lost"))  # pyright: ignore[reportPrivateUsage]

    with monkeypatch.context() as patched:
        patched.setattr(DeltaTableDatabase, "_commit_once", always_lose)
        with pytest.raises(CommitFailedError):
            db.flush_batch(results)
    assert db._pending_batches.get("results") is not None  # pyright: ignore[reportPrivateUsage]
    db.flush()
    db.flush()
    stored = DeltaTableDatabase(tmp_path).get_all_records(
        records, record_id_column="rid"
    )
    assert stored is None or stored.num_rows == 0


@pytest.mark.parametrize(
    "interrupted", ["the wait", "the commit"], ids=["in the wait", "in the commit"]
)
def test_an_interrupted_retry_keeps_the_batch_queued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupted: str
) -> None:
    """Review of PR 511: a ``KeyboardInterrupt`` during the wait between attempts, or
    during an attempt, after a lost commit. A lost attempt wrote nothing: the
    interrupt propagates, the batch and its ids are queued again (with a batch of
    another table, untouched), and a later flush commits every row once."""
    db = DeltaTableDatabase(tmp_path)
    other = ("other",)
    db.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)
    db.add_records(PATH, _records(2, 20), record_id_column="rid")
    db.add_records(PATH, _records(3, 30), record_id_column="rid")
    real_merge = deltalake.DeltaTable.merge
    attempts: list[int] = []

    def lose(self: Any, *args: Any, **kwargs: Any) -> Any:
        attempts.append(1)
        if interrupted == "the commit" and len(attempts) > 1:
            raise KeyboardInterrupt
        raise CommitFailedError("another writer committed first")

    def interrupt(attempt: int) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(deltalake.DeltaTable, "merge", lose)
        if interrupted == "the wait":
            patched.setattr(delta_lake_databases, "_sleep_before_retry", interrupt)
        with pytest.raises(KeyboardInterrupt):
            db.flush_batch(PATH)
    assert deltalake.DeltaTable.merge is real_merge
    pending = db._pending_batches  # pyright: ignore[reportPrivateUsage]
    assert pending["t"].num_rows == 2
    assert db._pending_record_ids["t"] == {b"\x02", b"\x03"}  # pyright: ignore[reportPrivateUsage]
    db.add_records(other, _records(4, 40), record_id_column="rid")
    db.flush()
    assert not db._pending_batches  # pyright: ignore[reportPrivateUsage]
    assert _stored(tmp_path) == [(b"\x01", 10), (b"\x02", 20), (b"\x03", 30)]


@pytest.mark.parametrize("commits", [1, 2], ids=["same version", "another version"])
def test_a_table_created_again_is_not_read_with_the_old_tables_ids(
    tmp_path: Path, commits: int
) -> None:
    """Review of PR 511: another writer removes the table and creates it again, so it
    starts over at version 0. A commit of this database onto it must not take the old
    table's ids for the new one's: a later ``skip_duplicates`` add of an id only the
    old table held is stored, and one the new table holds is skipped."""
    import shutil

    db = DeltaTableDatabase(tmp_path)
    db.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)
    assert db.get_record_by_id(PATH, b"\x01") is not None  # its ids are read
    shutil.rmtree(tmp_path / "t")
    other = DeltaTableDatabase(tmp_path)
    for n in range(2, 2 + commits):
        other.add_records(PATH, _records(n, 20), record_id_column="rid", flush=True)
    db.add_records(PATH, _records(9, 90), record_id_column="rid", flush=True)
    both = pa.concat_tables([_records(1, 11), _records(2, 21)])
    db.add_records(PATH, both, record_id_column="rid", skip_duplicates=True, flush=True)
    assert _stored(tmp_path) == sorted(
        [(b"\x01", 11), (b"\x09", 90)]
        + [(bytes([n]), 20) for n in range(2, 2 + commits)]
    )


@pytest.mark.parametrize("stored", [False, True], ids=["new table", "stored table"])
def test_an_id_already_queued_is_refused_without_skip_duplicates(
    tmp_path: Path, stored: bool
) -> None:
    """Review of PR 511: an id queued, added again without ``skip_duplicates``, would
    be committed twice (both rows are ids the stored table does not hold). It is
    refused with ``ValueError``, as the in-memory database refuses it, and nothing of
    that add is queued; with ``skip_duplicates`` the queued row is kept."""
    db = DeltaTableDatabase(tmp_path)
    if stored:
        db.add_records(PATH, _records(9, 90), record_id_column="rid", flush=True)
    db.add_records(
        PATH,
        pa.concat_tables([_records(1, 10), _records(2, 20)]),
        record_id_column="rid",
    )
    again = pa.concat_tables([_records(3, 30), _records(2, 21)])
    with pytest.raises(ValueError, match="already exist in the pending batch"):
        db.add_records(PATH, again, record_id_column="rid")
    assert db._pending_batches["t"].num_rows == 2  # pyright: ignore[reportPrivateUsage]
    db.add_records(PATH, again, record_id_column="rid", skip_duplicates=True)
    db.flush()
    expected = [(b"\x01", 10), (b"\x02", 20), (b"\x03", 30)]
    assert _stored(tmp_path) == sorted(expected + ([(b"\x09", 90)] if stored else []))


@pytest.mark.parametrize("change", ["created again", "row deleted"])
def test_a_row_is_skipped_as_stored_only_if_the_table_holds_it_now(
    tmp_path: Path, change: str
) -> None:
    """Review of PR 511: the database holds a handle and ids of the table; another
    writer creates the table again at the same version, or deletes a stored row. A
    ``skip_duplicates`` add drops a row as stored only if the table at the path holds
    its id now: the old id is stored, an id the table holds is skipped, a new id is
    stored."""
    import shutil

    db = DeltaTableDatabase(tmp_path)
    db.add_records(
        PATH,
        pa.concat_tables([_records(1, 10), _records(5, 50)]),
        record_id_column="rid",
        flush=True,
    )
    db.add_records(PATH, _records(1, 11), record_id_column="rid", skip_duplicates=True)
    assert not db._pending_batches  # pyright: ignore[reportPrivateUsage]
    if change == "created again":
        shutil.rmtree(tmp_path / "t")
        DeltaTableDatabase(tmp_path).add_records(
            PATH, _records(2, 20), record_id_column="rid", flush=True
        )
        kept = [(b"\x02", 20)]
    else:
        deltalake.DeltaTable(str(tmp_path / "t")).delete("__record_id = X'01'")
        kept = [(b"\x05", 50)]
    added = pa.concat_tables([_records(1, 12), _records(2, 22), _records(3, 30)])
    db.add_records(
        PATH, added, record_id_column="rid", skip_duplicates=True, flush=True
    )
    new = [(b"\x01", 12), (b"\x03", 30)]
    if change == "row deleted":
        new.append((b"\x02", 22))
    assert _stored(tmp_path) == sorted(kept + new)


@pytest.mark.parametrize(
    ("initial_type", "replacement_id", "error_types"),
    [
        (pa.int64(), "replacement", "string.*int64"),
        (pa.uint64(), 9, "uint64.*int64"),
    ],
    ids=["integer-to-string", "unsigned-to-legacy-signed"],
)
def test_flush_refuses_queued_ids_after_an_independent_schema_overwrite(
    tmp_path: Path,
    initial_type: pa.DataType,
    replacement_id: str | int,
    error_types: str,
) -> None:
    """A warm handle's queued writes must satisfy the schema loaded at flush."""
    db = DeltaTableDatabase(tmp_path)
    db.add_records(
        PATH,
        pa.table({"id": pa.array([1], type=initial_type), "value": [10]}),
        flush=True,
    )
    initial = db.get_all_records(PATH)
    assert initial is not None and initial["value"].to_pylist() == [10]

    uri = str(tmp_path.joinpath(*PATH))
    replacement = pa.table({"__record_id": [replacement_id], "value": [90]})
    deltalake.write_deltalake(
        uri, replacement, mode="overwrite", schema_mode="overwrite"
    )
    overwritten_version = deltalake.DeltaTable(uri).version()

    db.add_records(
        PATH,
        pa.table({"id": pa.array([2, 3], type=initial_type), "value": [20, 30]}),
        skip_duplicates=True,
        schema_handling="coerce",
    )
    with pytest.raises(
        InputValidationError, match=rf"__record_id.*{error_types}.*no longer queued"
    ):
        db.flush()
    assert deltalake.DeltaTable(uri).version() == overwritten_version
    current = db.get_all_records(PATH, record_id_column="id")
    assert current is not None
    assert current.to_pylist() == [{"id": replacement_id, "value": 90}]


@pytest.mark.parametrize("replaced", [True, False], ids=["replaced", "own table"])
def test_a_create_followed_by_another_writers_table_is_not_seeded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replaced: bool
) -> None:
    """Review of PR 511: this database creates the table with ids 1 and 2; another
    writer creates it again at the path (version 0, with id 7) before the reload. The
    ids of the create are not taken for the reloaded table's: a later
    ``skip_duplicates`` add of 1 is stored and of 7 skipped. Without the replacement,
    the create's ids are kept, and the table is not read again for them."""
    import shutil

    real_write = deltalake.write_deltalake

    def create(table_or_uri: Any, data: Any, *args: Any, **kwargs: Any) -> Any:
        real_write(table_or_uri, data, *args, **kwargs)
        if replaced and kwargs.get("mode") == "error":
            shutil.rmtree(str(table_or_uri))
            real_write(
                str(table_or_uri),
                _records(7, 70).rename_columns(["__record_id", "a", "z"]),
            )

    db = DeltaTableDatabase(tmp_path)
    with monkeypatch.context() as patched:
        patched.setattr(deltalake, "write_deltalake", create)
        db.add_records(
            PATH,
            pa.concat_tables([_records(1, 10), _records(2, 20)]),
            record_id_column="rid",
            flush=True,
        )
    snapshot = db._snapshots["t"]  # pyright: ignore[reportPrivateUsage]
    assert (snapshot.ids is None) == replaced
    added = pa.concat_tables([_records(1, 11), _records(7, 71), _records(3, 30)])
    db.add_records(
        PATH, added, record_id_column="rid", skip_duplicates=True, flush=True
    )
    if replaced:
        expected = [(b"\x01", 11), (b"\x03", 30), (b"\x07", 70)]
    else:
        expected = [(b"\x01", 10), (b"\x02", 20), (b"\x03", 30), (b"\x07", 71)]
    assert _stored(tmp_path) == expected


@pytest.mark.parametrize("queued_clash", [False, True], ids=["plain", "a queued x"])
@pytest.mark.parametrize(
    "order", [(1, 2), (2, 1)], ids=["cached id first", "new id first"]
)
def test_an_id_another_writer_added_is_skipped_once_the_table_is_reloaded(
    tmp_path: Path, order: tuple[int, int], queued_clash: bool
) -> None:
    """Review of PR 511: the database holds ids 1 (cached); another writer adds 2. A
    ``skip_duplicates`` add of 1 and 2, in either order, reloads the table for id 1
    and skips every id it holds then, 2 included: nothing is queued. With a column
    ``x`` queued for another id, rows holding ``X`` whose ids are all stored are
    skipped, not refused for the case clash."""
    db = DeltaTableDatabase(tmp_path)
    db.add_records(PATH, _records(1, 10), record_id_column="rid", flush=True)
    db.add_records(PATH, _records(1, 11), record_id_column="rid", skip_duplicates=True)
    DeltaTableDatabase(tmp_path).add_records(
        PATH, _records(2, 20), record_id_column="rid", flush=True
    )
    if queued_clash:
        db.add_records(
            PATH,
            _records(3, 30).append_column("x", pa.array([1])),
            record_id_column="rid",
        )
    added = pa.concat_tables([_records(n, 99) for n in order])
    if queued_clash:
        added = added.append_column("X", pa.array([1, 2]))
    db.add_records(PATH, added, record_id_column="rid", skip_duplicates=True)
    pending = db._pending_batches.get("t")  # pyright: ignore[reportPrivateUsage]
    assert (0 if pending is None else pending.num_rows) == (1 if queued_clash else 0)
    db.flush()
    expected = [(b"\x01", 10), (b"\x02", 20)]
    if queued_clash:
        expected.append((b"\x03", 30))
    assert _stored(tmp_path) == expected


@pytest.mark.parametrize(
    ("id_type", "initial", "contested"),
    [
        (
            pa.timestamp("us"),
            datetime.datetime(2026, 1, 1),
            datetime.datetime(2026, 1, 2),
        ),
        (pa.decimal128(38, 18), decimal.Decimal("1.125"), decimal.Decimal("2.125")),
        (pa.float64(), 1.125, 2.125),
    ],
    ids=["timestamp", "decimal", "float"],
)
def test_typed_record_ids_have_no_file_statistics_and_keep_the_first_commit(
    tmp_path: Path, id_type: pa.DataType, initial: Any, contested: Any
) -> None:
    """The typed ID must not let a MERGE miss a concurrent write to that ID."""
    a, b = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)

    def rows(rid: Any, value: int) -> pa.Table:
        return pa.table({"id": pa.array([rid], type=id_type), "v": [value]})

    a.add_records(PATH, rows(initial, 0), flush=True)
    a.add_records(PATH, rows(contested, 1))
    with _commit_after_load(
        a, lambda: b.add_records(PATH, rows(contested, 2), flush=True)
    ):
        a.flush()

    props = deltalake.DeltaTable(str(tmp_path / "t")).metadata().configuration
    assert props["delta.dataSkippingStatsColumns"] == "`v`"
    stored = DeltaTableDatabase(tmp_path).get_all_records(PATH, record_id_column="id")
    assert stored is not None
    assert stored.sort_by("id").to_pylist() == [
        {"id": initial, "v": 0},
        {"id": contested, "v": 2},
    ]
    with pytest.raises(ValueError, match="already exist.*stored"):
        a.add_records(PATH, rows(contested, 3))
