"""Exercise generation leases against the local SDK fake."""

from __future__ import annotations

import warnings
from collections.abc import Iterator, Sequence
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod.databases import spiraldb_connector, spiraldb_lease
from orcapod.databases.spiraldb_connector import SpiralDBConnector
from orcapod.databases.spiraldb_lease import (
    LeaseBusyError,
    Lease,
    LeaseError,
    acquire,
    check,
    clear,
    release,
)
from orcapod.databases.store_table_names import (
    SPIRAL_LEASE_KEY_PREFIX,
    STORE_TABLE_NAME_PREFIX,
    is_spiral_lease_table_name,
    spiral_lease_table_name,
    store_table_name,
)
from tests.test_databases import fake_spiral_sdk as fake

_PROJECT = "project"
_DATASET = "dataset"


@pytest.fixture
def client(tmp_path: Path) -> Iterator[fake.FakeClient]:
    """Install the fake for one test and return its SDK-shaped client."""
    with fake.install(tmp_path):
        yield fake.FakeClient()


def test_take_check_release_and_retake(client: fake.FakeClient) -> None:
    """A released lease can be released again, and a new acquire takes the next generation."""
    first = acquire(client, _PROJECT, _DATASET, owner="first run")
    check(client, first)
    release(client, first)
    release(client, first)
    second = acquire(client, _PROJECT, _DATASET, owner="second run")
    assert second.table_id != first.table_id
    release(client, first)
    check(client, second)
    with pytest.raises(LeaseError, match="released"):
        check(client, first)


def test_lease_operations_raise_no_keyed_table_deprecation(
    client: fake.FakeClient,
) -> None:
    """Lease operations raise no keyed-table deprecation warning.

    Every keyed-table open and create of a lease goes through the connector's helpers,
    which ignore the SDK's keyed-table deprecation for their own calls, also after an
    earlier open made before the error filter.
    """
    earlier = acquire(client, _PROJECT, _DATASET, owner="earlier run")
    release(client, earlier)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        lease = acquire(client, _PROJECT, _DATASET, owner="checked run")
        check(client, lease)
        release(client, lease)
        clear(client, _PROJECT, _DATASET, lease.table_id, confirm_writer_stopped=True)
        with pytest.raises(LeaseError, match="released"):
            check(client, lease)


def test_crashed_holder_refuses_until_manually_cleared(client: fake.FakeClient) -> None:
    """A held lease refuses others, naming the clear call, until it is cleared by ID."""
    first = acquire(client, _PROJECT, _DATASET, owner="same owner")
    other = fake.FakeClient()
    for _ in range(2):
        with pytest.raises(LeaseBusyError) as refused:
            _ = acquire(other, _PROJECT, _DATASET, owner="same owner")
        message = str(refused.value)
        assert _DATASET in message
        assert first.table_id in message
        assert "same owner" in message
        assert (
            f"spiraldb_lease.clear(client, {_PROJECT!r}, {_DATASET!r}, "
            f"{first.table_id!r}, confirm_writer_stopped=True)"
        ) in message
        assert "all its pending writes have settled" in message
    with pytest.raises(ValueError, match="stopped and all its pending writes have"):
        clear(other, _PROJECT, _DATASET, first.table_id, confirm_writer_stopped=False)
    check(client, first)
    clear(other, _PROJECT, _DATASET, first.table_id, confirm_writer_stopped=True)
    second = acquire(other, _PROJECT, _DATASET, owner="next run")
    with pytest.raises(LeaseError, match="not the newest"):
        clear(other, _PROJECT, _DATASET, first.table_id, confirm_writer_stopped=True)
    check(other, second)
    with pytest.raises(LeaseError, match="released"):
        check(client, first)


@pytest.mark.parametrize("winner_releases", [False, True])
def test_two_writers_that_observed_the_same_generation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, winner_releases: bool
) -> None:
    """Two writers racing for one generation: the loser is refused, told to retry if
    the winner already released."""
    create = fake.FakeProject.create_keyed_table
    attempted: list[str] = []

    def racing_create(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        attempted.append(name)
        if len(attempted) == 1:
            other = fake.FakeClient()
            winner = acquire(other, _PROJECT, _DATASET, owner="winner")
            check(other, winner)
            if winner_releases:
                release(other, winner)
        return create(project, dataset, name, key_schema, exist_ok=exist_ok)

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", racing_create)
    with pytest.raises(LeaseBusyError, match="winner") as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="loser")
    assert attempted == [spiral_lease_table_name(1)] * 2
    if winner_releases:
        assert "Retry acquisition" in str(refused.value)
        assert "confirm_writer_stopped=True" not in str(refused.value)
        check(client, acquire(client, _PROJECT, _DATASET, owner="loser retry"))
    else:
        assert "confirm_writer_stopped=True" in str(refused.value)


def test_crash_between_create_and_owner_record(client: fake.FakeClient) -> None:
    """A bare claim with no owner row refuses others until it is cleared."""
    # A process that stops after exclusive creation leaves only its claim key.
    key = f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 32}"
    _ = client.project(_PROJECT).create_keyed_table(
        _DATASET,
        spiral_lease_table_name(1),
        pa.schema([pa.field(key, pa.large_string(), nullable=False)]),
    )
    with pytest.raises(LeaseBusyError, match="owner unknown") as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="second")
    clear(
        client, _PROJECT, _DATASET, refused.value.table_id, confirm_writer_stopped=True
    )
    check(client, acquire(client, _PROJECT, _DATASET, owner="third"))


def test_stale_clear_cannot_be_overwritten_by_late_owner_record(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clear that lands before the owner row keeps the lease released.

    The hook runs before the owner write commits; that write then commits.
    """
    append = fake.FakeKeyedTable.append
    ids: list[str] = []

    def clear_before_append(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        if not ids:
            ids.append(table.resource_id)
            clear(
                client,
                _PROJECT,
                _DATASET,
                table.resource_id,
                confirm_writer_stopped=True,
            )
            next_lease = acquire(client, _PROJECT, _DATASET, owner="next")
            ids.append(next_lease.table_id)
        return append(table, rows)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", clear_before_append)
    with pytest.raises(LeaseError, match="released"):
        _ = acquire(client, _PROJECT, _DATASET, owner="old")
    with pytest.raises(LeaseBusyError) as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="third")
    assert refused.value.table_id == ids[-1]


@pytest.mark.parametrize("reply", ["timeout", "conflict"])
def test_create_reply_reconciles_the_callers_token(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, reply: str
) -> None:
    """A create whose reply is lost (timeout) or answered 409 is the caller's claim.

    ``lose_reply`` commits the create before it raises or creates again.
    """
    create = fake.FakeProject.create_keyed_table

    def lose_reply(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        _ = create(project, dataset, name, key_schema, exist_ok=exist_ok)
        if reply == "conflict":
            return create(project, dataset, name, key_schema, exist_ok=exist_ok)
        raise TimeoutError("lost reply")

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", lose_reply)
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    check(client, holder)


def test_create_reply_reports_an_unexpected_claim_token(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A create that returns a table with another claim key is refused."""
    create = fake.FakeProject.create_keyed_table
    other_key = f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 32}"

    def return_another_claim(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        _key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        schema = pa.schema([pa.field(other_key, pa.large_string(), nullable=False)])
        return create(project, dataset, name, schema, exist_ok=exist_ok)

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", return_another_claim)
    with pytest.raises(LeaseError, match="Unexpected claim token"):
        _ = acquire(client, _PROJECT, _DATASET, owner="first")


@pytest.mark.parametrize("own_claim", [True, False])
def test_create_interruption_releases_only_the_callers_claim(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, own_claim: bool
) -> None:
    """An interrupted create releases the generation only when it carries the caller's
    key. ``interrupt_create`` commits the create before it raises."""
    create = fake.FakeProject.create_keyed_table
    interrupted = KeyboardInterrupt("create reply interrupted")

    def interrupt_create(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        if not own_claim:
            other_key = f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 32}"
            key_schema = pa.schema(
                [pa.field(other_key, pa.large_string(), nullable=False)]
            )
        _ = create(project, dataset, name, key_schema, exist_ok=exist_ok)
        raise interrupted

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeProject, "create_keyed_table", interrupt_create)
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
        assert caught.value is interrupted

    if own_claim:
        check(client, acquire(client, _PROJECT, _DATASET, owner="next"))
    else:
        with pytest.raises(LeaseBusyError, match="owner unknown"):
            _ = acquire(client, _PROJECT, _DATASET, owner="next")


@pytest.mark.parametrize("owner_reply", ["lost", "failed", "interrupted"])
def test_acquire_recovers_or_releases_after_owner_write_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, owner_reply: str
) -> None:
    """A failed owner write releases the claim; a lost reply that committed holds.

    ``fail_owner_write`` commits the owner row before raising only for ``lost``.
    """
    append = fake.FakeKeyedTable.append

    def fail_owner_write(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        if rows.column("owner").null_count == rows.num_rows:
            return append(table, rows)
        if owner_reply == "lost":
            _ = append(table, rows)
        if owner_reply == "interrupted":
            raise KeyboardInterrupt
        raise TimeoutError("owner write reply unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", fail_owner_write)
        if owner_reply == "lost":
            holder = acquire(client, _PROJECT, _DATASET, owner="writer")
            check(client, holder)
            release(client, holder)
        elif owner_reply == "interrupted":
            with pytest.raises(KeyboardInterrupt):
                _ = acquire(client, _PROJECT, _DATASET, owner="interrupted")
        else:
            with pytest.raises(LeaseError, match="no owner record"):
                _ = acquire(client, _PROJECT, _DATASET, owner="failed")

    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


@pytest.mark.parametrize("failed_call", ["open", "scan", "scan_after_write_error"])
def test_acquire_releases_after_verification_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, failed_call: str
) -> None:
    """A verification failure after the claim releases it and keeps the error.

    ``lose_owner_reply`` commits the owner row before it raises.
    """
    append = fake.FakeKeyedTable.append
    unavailable_error = TimeoutError("verification unavailable")

    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise unavailable_error

    def lose_owner_reply(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        result = append(table, rows)
        if rows.column("owner").null_count == 0:
            raise TimeoutError("owner write reply unavailable")
        return result

    with monkeypatch.context() as patch:
        if failed_call == "open":
            patch.setattr(fake.FakeClient, "keyed_table_by_id", unavailable)
        else:
            patch.setattr(fake.FakeKeyedTable, "scan", unavailable)
        if failed_call == "scan_after_write_error":
            patch.setattr(fake.FakeKeyedTable, "append", lose_owner_reply)
        if failed_call == "open":
            with pytest.raises(LeaseError, match="Could not reopen") as reopened:
                _ = acquire(client, _PROJECT, _DATASET, owner="first")
            assert reopened.value.__cause__ is unavailable_error
        else:
            with pytest.raises(
                TimeoutError, match="verification unavailable"
            ) as caught:
                _ = acquire(client, _PROJECT, _DATASET, owner="first")
            assert caught.value is unavailable_error
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


def test_acquire_reports_cleanup_failure_with_generation_id(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the release after a failed acquire also fails, the note names the table ID.
    No write commits."""

    def unavailable(*_args: object) -> None:
        raise TimeoutError("writes unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", unavailable)
        with pytest.raises(LeaseError, match="no owner record") as failed:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")

    with pytest.raises(LeaseBusyError) as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="next")
    assert any(
        "Releasing the failed acquisition also failed" in note
        and refused.value.table_id in note
        for note in failed.value.__notes__
    )
    clear(
        client, _PROJECT, _DATASET, refused.value.table_id, confirm_writer_stopped=True
    )
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


def test_release_reports_a_failed_reopen_as_a_lease_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed reopen on release is a chained ``LeaseError`` naming the table ID."""
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    cause = TimeoutError("reopen unavailable")

    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise cause

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeClient, "keyed_table_by_id", unavailable)
        with pytest.raises(LeaseError, match=holder.table_id) as failed:
            release(client, holder)
    assert failed.value.__cause__ is cause
    release(client, holder)
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


def test_release_from_another_process_is_refused_before_the_reopen(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process's release is refused before the table is reopened."""
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    elsewhere = Lease(holder.table_id, holder.key, holder.pid + 1)

    def unexpected_open(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("the lease table was reopened")

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeClient, "keyed_table_by_id", unexpected_open)
        with pytest.raises(RuntimeError) as refused:
            release(client, elsewhere)
    assert not isinstance(refused.value, LeaseError)
    release(client, holder)


def test_interrupted_cleanup_keeps_the_acquisition_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An interrupted release after a failed acquire keeps the acquisition error.

    ``interrupt_release`` commits the owner row and raises before the release commits.
    """
    append = fake.FakeKeyedTable.append
    verification_error = TimeoutError("verification unavailable")

    def interrupt_release(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        if rows.column("owner").null_count == 0:
            return append(table, rows)
        raise KeyboardInterrupt

    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise verification_error

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", interrupt_release)
        patch.setattr(fake.FakeKeyedTable, "scan", unavailable)
        with pytest.raises(TimeoutError) as failed:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    assert failed.value is verification_error
    with pytest.raises(LeaseBusyError) as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="next")
    assert any(
        "Releasing the failed acquisition also failed" in note
        and refused.value.table_id in note
        and "KeyboardInterrupt" in note
        for note in failed.value.__notes__
    )
    clear(
        client, _PROJECT, _DATASET, refused.value.table_id, confirm_writer_stopped=True
    )


@pytest.mark.parametrize("landed", [True, False])
def test_release_reply_lost(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, landed: bool
) -> None:
    """A release whose reply is lost holds if it committed and raises if it did not.

    ``lose_reply`` commits the release before raising only when ``landed``.
    """
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    append = fake.FakeKeyedTable.append

    def lose_reply(table: fake.FakeKeyedTable, rows: pa.Table) -> fake.FakeKeyedTable:
        if landed:
            _ = append(table, rows)
        raise TimeoutError("lost reply")

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "append", lose_reply)
        if landed:
            release(client, holder)
        else:
            with pytest.raises(LeaseError, match=holder.table_id):
                release(client, holder)
    if landed:
        check(client, acquire(client, _PROJECT, _DATASET, owner="next"))
    else:
        with pytest.raises(LeaseBusyError):
            _ = acquire(client, _PROJECT, _DATASET, owner="next")


@pytest.mark.parametrize("reverse", [False, True])
def test_numbered_lease_tables_are_hidden_but_database_tables_are_visible(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, reverse: bool
) -> None:
    """Generations are hidden from listings; database and look-alike tables stay visible
    and cannot be cleared."""
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    lease_name = spiral_lease_table_name(1)
    full_path = [lease_name, "records"]
    names = [
        store_table_name(path, hint_length=96, digest_length=64)
        for path in (full_path, full_path[::-1])
    ]
    assert names[0] != names[1]
    lookalike = f"{lease_name}report"
    assert is_spiral_lease_table_name(lease_name)
    assert not lease_name.startswith(STORE_TABLE_NAME_PREFIX)
    assert not is_spiral_lease_table_name(lookalike)
    key_schema = pa.schema([pa.field("id", pa.int64())])
    for name in reversed(names) if reverse else names:
        assert not is_spiral_lease_table_name(name)
        data = client.project(_PROJECT).create_keyed_table(_DATASET, name, key_schema)
        with pytest.raises(LeaseError, match=data.resource_id):
            clear(
                client,
                _PROJECT,
                _DATASET,
                data.resource_id,
                confirm_writer_stopped=True,
            )
    _ = client.project(_PROJECT).create_keyed_table(_DATASET, lookalike, key_schema)

    monkeypatch.setattr(fake, "list_page_size", 1)
    with SpiralDBConnector(_PROJECT, dataset=_DATASET) as connector:
        assert connector.get_table_names() == sorted([*names, lookalike])
        for name in [*names, lookalike]:
            assert connector.lookup_table(name).key_columns == ["id"]
        with pytest.raises(ValueError, match="reserved"):
            _ = connector.lookup_table(lease_name)
    check(client, holder)


def test_release_and_clear_keep_the_generation_sequence_contiguous(
    client: fake.FakeClient,
) -> None:
    """Release and clear keep every generation, so the sequence stays contiguous."""
    first = acquire(client, _PROJECT, _DATASET, owner="first")
    release(client, first)
    second = acquire(client, _PROJECT, _DATASET, owner="second")
    clear(client, _PROJECT, _DATASET, second.table_id, confirm_writer_stopped=True)
    third = acquire(client, _PROJECT, _DATASET, owner="third")
    assert [
        client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(i)).resource_id
        for i in range(1, 4)
    ] == [first.table_id, second.table_id, third.table_id]
    with pytest.raises(LeaseBusyError, match=third.table_id):
        _ = acquire(client, _PROJECT, _DATASET, owner="fourth")


def test_connector_reserves_generation_names_even_without_a_claim_key(
    client: fake.FakeClient,
) -> None:
    """The connector reserves generation names; a non-lease table under one blocks
    acquire and cannot be cleared."""
    name = spiral_lease_table_name(1)
    with SpiralDBConnector(_PROJECT, dataset=_DATASET) as connector:
        with pytest.raises(ValueError, match="reserved"):
            connector.create_table_if_not_exists(name, [], "id")
        with pytest.raises(ValueError, match="reserved"):
            _ = connector.lookup_table(name)
    table = client.project(_PROJECT).create_keyed_table(
        _DATASET, name, pa.schema([pa.field("id", pa.int64())])
    )
    with SpiralDBConnector(_PROJECT, dataset=_DATASET) as connector:
        assert connector.get_table_names() == []
        with pytest.raises(ValueError, match="reserved"):
            _ = connector.lookup_table(name)
    with pytest.raises(LeaseError, match=table.resource_id):
        _ = acquire(client, _PROJECT, _DATASET, owner="writer")
    with pytest.raises(LeaseError, match=table.resource_id):
        clear(
            client, _PROJECT, _DATASET, table.resource_id, confirm_writer_stopped=True
        )
    assert client.keyed_table_by_id(table.resource_id).version_id == table.version_id


@pytest.mark.parametrize("past_generations", [0, 40])
def test_listing_skips_generations_without_any_sdk_table_opens(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, past_generations: int
) -> None:
    """A listing skips generations by name without opening any table."""
    for _ in range(past_generations):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
    name = store_table_name(["records"], hint_length=96, digest_length=64)
    _ = client.project(_PROJECT).create_keyed_table(
        _DATASET, name, pa.schema([pa.field("id", pa.int64())])
    )

    def unexpected_open(*_args: object, **_kwargs: object) -> None:
        pytest.fail("listing opened a keyed table")

    monkeypatch.setattr(fake.FakeClient, "keyed_table_by_id", unexpected_open)
    monkeypatch.setattr(fake.FakeClient, "keyed_table", unexpected_open)
    with SpiralDBConnector(_PROJECT, dataset=_DATASET) as connector:
        assert connector.get_table_names() == [name]


@pytest.mark.parametrize("dropped_generation", [1, 2])
def test_manual_deletion_can_admit_a_second_holder(
    client: fake.FakeClient, dropped_generation: int
) -> None:
    """Dropping a generation by hand breaks the sequence and admits a second holder."""
    for _ in range(3):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
    first = acquire(client, _PROJECT, _DATASET, owner="first")
    name = spiral_lease_table_name(dropped_generation)
    fake.ExternalProject(_PROJECT).drop_table(f"{_DATASET}.{name}")
    second = acquire(client, _PROJECT, _DATASET, owner="second")
    check(client, first)
    check(client, second)
    assert first.table_id != second.table_id


def test_other_datasets_have_independent_leases(client: fake.FakeClient) -> None:
    """Each dataset has its own generation sequence."""
    first = acquire(client, _PROJECT, _DATASET, owner="first")
    second = acquire(client, _PROJECT, "other", owner="second")
    assert first.table_id != second.table_id
    check(client, first)
    check(client, second)


@pytest.mark.parametrize("late_create_wins", [False, True])
def test_create_that_arrives_after_timeout_never_grants_a_second_lease(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, late_create_wins: bool
) -> None:
    """A create that commits after its timeout never yields two holders.

    ``delay_create`` commits nothing; the test commits the pending create later.
    """
    create = fake.FakeProject.create_keyed_table
    pending: list[tuple[fake.FakeProject, str, str, pa.Schema]] = []

    def delay_create(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        assert not exist_ok
        pending.append((project, dataset, name, key_schema))
        raise TimeoutError("request still in flight")

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeProject, "create_keyed_table", delay_create)
        with pytest.raises(LeaseError, match="Could not confirm"):
            _ = acquire(client, _PROJECT, _DATASET, owner="delayed")

    other = fake.FakeClient()
    if late_create_wins:
        table = create(*pending[0])
        with pytest.raises(LeaseBusyError, match=table.resource_id):
            _ = acquire(other, _PROJECT, _DATASET, owner="second")
    else:
        holder = acquire(other, _PROJECT, _DATASET, owner="second")
        with pytest.raises(fake.SpiralError, match="409"):
            _ = create(*pending[0])
        check(other, holder)


def _count_opens_by_name(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record the name of every open by name from now on."""
    open_by_name = fake.FakeClient.keyed_table
    probes: list[str] = []

    def count_open(
        instance: fake.FakeClient,
        project: str,
        dataset: str,
        name: str,
        *,
        asof: int | None = None,
    ) -> fake.FakeKeyedTable:
        probes.append(name)
        return open_by_name(instance, project, dataset, name, asof=asof)

    monkeypatch.setattr(fake.FakeClient, "keyed_table", count_open)
    return probes


def _count_listings(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record every page request of the dataset listing from now on."""
    listing = fake.fake_http_get_json
    pages: list[str] = []

    def count(url: str, token: str | None) -> dict[str, object]:
        pages.append(url)
        return listing(url, token)

    monkeypatch.setattr(spiraldb_connector, "_http_get_json", count)
    return pages


@pytest.mark.parametrize("past_generations", [0, 1, 19, 40])
def test_generation_search_opens_the_newest_and_probes_the_next(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, past_generations: int
) -> None:
    """Finding the newest generation takes one listing of the dataset, an open of the
    newest generation it shows and one probe of the next: never a search by name
    (ITL-1899: 17 opens for about 380 generations before)."""
    for _ in range(past_generations):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
    probes = _count_opens_by_name(monkeypatch)
    pages = _count_listings(monkeypatch)
    current = acquire(client, _PROJECT, _DATASET, owner="current")
    newest = [spiral_lease_table_name(past_generations)] if past_generations else []
    assert probes == [*newest, spiral_lease_table_name(past_generations + 1)]
    # One listing (of one or more pages), no other.
    assert pages and all("pageToken" in page for page in pages[1:])
    assert (
        client.keyed_table(
            _PROJECT, _DATASET, spiral_lease_table_name(past_generations + 1)
        ).resource_id
        == current.table_id
    )


@pytest.mark.parametrize("hidden", [1, 3])
def test_a_lagging_listing_still_finds_the_newest_generation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, hidden: int
) -> None:
    """A listing that does not show the newest generations yet ends where it ends: the
    generations after it are found by name, so a held newest generation still refuses
    and a released one is followed by the next."""
    for _ in range(4):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    listed = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]
    lagging = {spiral_lease_table_name(5 - i) for i in range(hidden)}

    def lag(client: object, project_id: str, dataset: str) -> dict[str, str]:
        return {
            table_id: name
            for table_id, name in listed(client, project_id, dataset).items()
            if name not in lagging
        }

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", lag)
    other = fake.FakeClient()
    with pytest.raises(LeaseBusyError, match=holder.table_id):
        _ = acquire(other, _PROJECT, _DATASET, owner="second")
    release(client, holder)
    after = acquire(other, _PROJECT, _DATASET, owner="after")
    assert (
        client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(6)).resource_id
        == after.table_id
    )
    with pytest.raises(LeaseError, match="not the newest"):
        clear(other, _PROJECT, _DATASET, holder.table_id, confirm_writer_stopped=True)
    clear(other, _PROJECT, _DATASET, after.table_id, confirm_writer_stopped=True)


def test_a_listed_generation_that_does_not_open_falls_back_to_the_search(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A listing that shows a generation the service then does not open is not trusted:
    the generation sequence is searched by name, as before the listing."""
    for _ in range(3):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
    listed = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]

    def ahead(client: object, project_id: str, dataset: str) -> dict[str, str]:
        return {
            **listed(client, project_id, dataset),
            "table_ahead": spiral_lease_table_name(4),
        }

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", ahead)
    lease = acquire(client, _PROJECT, _DATASET, owner="current")
    assert (
        client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(4)).resource_id
        == lease.table_id
    )


def test_lookup_error_never_licenses_creation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed generation lookup never leads to a create."""

    def unavailable(*_args: object) -> fake.FakeKeyedTable:
        raise fake.SpiralError("remote service returned an unknown error (status 404)")

    def never_create(*_args: object, **_kwargs: object) -> fake.FakeKeyedTable:
        pytest.fail("acquire attempted creation without a confirmed missing generation")

    monkeypatch.setattr(fake.FakeClient, "keyed_table", unavailable)
    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", never_create)
    with pytest.raises(fake.SpiralError, match="404"):
        _ = acquire(client, _PROJECT, _DATASET, owner="writer")


def test_interrupted_create_cleanup_failure_names_the_table_id(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second interruption during the cleanup of an interrupted create keeps the
    first and notes the claimed table ID. ``interrupt_create`` commits the create
    before it raises; ``interrupt_release`` commits nothing."""
    create = fake.FakeProject.create_keyed_table
    interrupted = KeyboardInterrupt("create reply interrupted")

    def interrupt_create(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        _ = create(project, dataset, name, key_schema, exist_ok=exist_ok)
        raise interrupted

    def interrupt_release(*_args: object) -> fake.FakeKeyedTable:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeProject, "create_keyed_table", interrupt_create)
        patch.setattr(fake.FakeKeyedTable, "append", interrupt_release)
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    assert caught.value is interrupted
    claimed = client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(1))
    assert any(
        "Reconciling interrupted writer lease creation" in note
        and claimed.resource_id in note
        and "KeyboardInterrupt" in note
        for note in caught.value.__notes__
    )


def test_interrupt_after_the_claim_releases_it(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An interruption after the claim is confirmed, before the owner write, releases
    the claim, so the next writer is not refused."""
    interrupted = KeyboardInterrupt("interrupted after the claim")

    def interrupt(*_args: object) -> Lease:
        raise interrupted

    with monkeypatch.context() as patch:
        patch.setattr(spiraldb_lease, "Lease", interrupt)
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    assert caught.value is interrupted
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


@pytest.mark.parametrize("raised", [KeyboardInterrupt, RuntimeError])
def test_a_failure_of_on_claim_releases_the_claim(
    client: fake.FakeClient, raised: type[BaseException]
) -> None:
    """``on_claim`` is given the verified lease inside the guard: when it raises or is
    interrupted, the claim is released before the error propagates, also after it
    recorded the lease (a second release of it is harmless)."""
    recorded: list[Lease] = []
    failure = raised("stopped while recording the claim")

    def on_claim(lease: Lease) -> None:
        recorded.append(lease)
        raise failure

    with pytest.raises(raised) as caught:
        _ = acquire(client, _PROJECT, _DATASET, owner="first", on_claim=on_claim)
    assert caught.value is failure
    assert len(recorded) == 1
    # Released by acquire itself, before any release of the caller's.
    with pytest.raises(LeaseError, match="released"):
        check(client, recorded[0])
    # A caller that recorded the lease releases it again: harmless.
    release(client, recorded[0])
    with pytest.raises(LeaseError, match="released"):
        check(client, recorded[0])
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


def test_on_claim_is_given_the_lease_acquire_returns(client: fake.FakeClient) -> None:
    """``on_claim`` is called once, with the lease ``acquire`` then returns."""
    recorded: list[Lease] = []
    lease = acquire(client, _PROJECT, _DATASET, owner="first", on_claim=recorded.append)
    assert recorded == [lease]
    check(client, lease)


def test_release_appends_the_claim_marker_without_reading_state(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    append = fake.FakeKeyedTable.append
    markers: list[pa.Table] = []

    def counted(table: fake.FakeKeyedTable, data: pa.Table) -> fake.FakeKeyedTable:
        markers.append(data)
        return append(table, data)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", counted)
    fake.scan_log.clear()
    release(client, holder)
    assert fake.scan_log == []
    assert len(markers) == 1
    assert markers[0][holder.key].to_pylist() == ["released"]
    assert markers[0]["owner"].to_pylist() == [None]


def test_a_failed_state_read_before_clear_is_a_lease_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ordinary failure reading the state before a release marker is a chained
    ``LeaseError`` naming the table ID; an interruption propagates unchanged."""
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    cause = TimeoutError("scan unavailable")
    interrupted = KeyboardInterrupt("scan interrupted")

    def run() -> None:
        clear(client, _PROJECT, _DATASET, holder.table_id, confirm_writer_stopped=True)

    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise cause

    def interrupt(*_args: object, **_kwargs: object) -> None:
        raise interrupted

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeKeyedTable, "scan", unavailable)
        with pytest.raises(LeaseError, match=holder.table_id) as failed:
            run()
        patch.setattr(fake.FakeKeyedTable, "scan", interrupt)
        with pytest.raises(KeyboardInterrupt) as caught:
            run()
    assert failed.value.__cause__ is cause
    assert caught.value is interrupted
    check(client, holder)


def test_clear_reports_a_failed_lookup_as_a_lease_error(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed lookup in ``clear`` is a chained ``LeaseError`` and writes nothing."""
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    cause = TimeoutError("lookup unavailable")

    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise cause

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeClient, "keyed_table", unavailable)
        patch.setattr(fake.FakeClient, "keyed_table_by_id", unavailable)
        with pytest.raises(LeaseError, match=holder.table_id) as failed:
            clear(
                client, _PROJECT, _DATASET, holder.table_id, confirm_writer_stopped=True
            )
    assert failed.value.__cause__ is cause
    check(client, holder)


def test_clear_refuses_a_table_that_is_not_the_newest_generation(
    client: fake.FakeClient,
) -> None:
    """``clear`` refuses, writing nothing, a user table with a lease-shaped key, an
    older generation and a generation of another dataset."""
    older = acquire(client, _PROJECT, _DATASET, owner="older")
    release(client, older)
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    elsewhere = acquire(client, _PROJECT, "other", owner="elsewhere")
    key = f"{SPIRAL_LEASE_KEY_PREFIX}{'b' * 32}"
    user = client.project(_PROJECT).create_keyed_table(
        _DATASET, "example", pa.schema([pa.field(key, pa.large_string(), False)])
    )
    for table_id in (user.resource_id, older.table_id, elsewhere.table_id):
        before = client.keyed_table_by_id(table_id).version_id
        with pytest.raises(LeaseError, match="not the newest") as refused:
            clear(client, _PROJECT, _DATASET, table_id, confirm_writer_stopped=True)
        assert table_id in str(refused.value)
        assert client.keyed_table_by_id(table_id).version_id == before
    check(client, holder)
    check(client, elsewhere)


def test_interrupt_during_token_verification_releases_the_claim(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An interruption while the created claim's token is verified releases the claim
    after a fresh lookup confirms the token, and the interruption propagates."""
    recognize = spiraldb_lease.spiral_lease_key_column
    interrupted = KeyboardInterrupt("interrupted during token verification")
    calls: list[int] = []

    def interrupt_first(keys: Sequence[str]) -> str | None:
        calls.append(1)
        if len(calls) == 1:
            raise interrupted
        return recognize(keys)

    with monkeypatch.context() as patch:
        patch.setattr(spiraldb_lease, "spiral_lease_key_column", interrupt_first)
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    assert caught.value is interrupted
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))


def test_interrupted_lost_reply_lookup_releases_the_claim(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A create that commits but loses its reply, followed by an interruption during
    the lost-reply lookup, releases the claim after a fresh lookup confirms the
    caller's token; the interruption propagates. ``lose_reply`` commits the create
    before it raises."""
    create = fake.FakeProject.create_keyed_table
    open_by_name = fake.FakeClient.keyed_table
    interrupted = KeyboardInterrupt("lost-reply lookup interrupted")
    created: list[str] = []
    lookups: list[str] = []

    def lose_reply(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        _ = create(project, dataset, name, key_schema, exist_ok=exist_ok)
        created.append(name)
        raise TimeoutError("lost reply")

    def interrupt_first_lookup(
        instance: fake.FakeClient,
        project: str,
        dataset: str,
        name: str,
        *,
        asof: int | None = None,
    ) -> fake.FakeKeyedTable:
        if created and not lookups:
            lookups.append(name)
            raise interrupted
        return open_by_name(instance, project, dataset, name, asof=asof)

    with monkeypatch.context() as patch:
        patch.setattr(fake.FakeProject, "create_keyed_table", lose_reply)
        patch.setattr(fake.FakeClient, "keyed_table", interrupt_first_lookup)
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    assert caught.value is interrupted
    assert lookups == [spiral_lease_table_name(1)]
    check(client, acquire(client, _PROJECT, _DATASET, owner="next"))
