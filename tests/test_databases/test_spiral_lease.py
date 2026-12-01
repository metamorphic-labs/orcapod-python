"""Exercise generation leases against the local SDK fake."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod.databases.spiraldb_connector import SpiralDBConnector
from orcapod.databases.spiraldb_lease import (
    LeaseBusyError,
    LeaseError,
    acquire,
    check,
    clear,
    release,
)
from orcapod.databases.store_table_names import (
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


def test_crashed_holder_refuses_until_manually_cleared(client: fake.FakeClient) -> None:
    first = acquire(client, _PROJECT, _DATASET, owner="same owner")
    other = fake.FakeClient()
    for _ in range(2):
        with pytest.raises(LeaseBusyError) as refused:
            _ = acquire(other, _PROJECT, _DATASET, owner="same owner")
        message = str(refused.value)
        assert _DATASET in message
        assert first.table_id in message
        assert "same owner" in message
        assert "confirm_writer_stopped=True" in message
    with pytest.raises(ValueError, match="stopped"):
        clear(other, first.table_id, confirm_writer_stopped=False)
    check(client, first)
    clear(other, first.table_id, confirm_writer_stopped=True)
    second = acquire(other, _PROJECT, _DATASET, owner="next run")
    clear(other, first.table_id, confirm_writer_stopped=True)
    check(other, second)
    with pytest.raises(LeaseError, match="released"):
        check(client, first)


@pytest.mark.parametrize("winner_releases", [False, True])
def test_two_writers_that_observed_the_same_generation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, winner_releases: bool
) -> None:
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
    with pytest.raises(LeaseBusyError, match="winner"):
        _ = acquire(client, _PROJECT, _DATASET, owner="loser")
    assert attempted == [spiral_lease_table_name(1)] * 2


def test_crash_between_create_and_owner_record(client: fake.FakeClient) -> None:
    with pytest.MonkeyPatch.context() as patch:

        def crash(_table: fake.FakeKeyedTable, _rows: pa.Table) -> fake.FakeKeyedTable:
            raise KeyboardInterrupt

        patch.setattr(fake.FakeKeyedTable, "append", crash)
        with pytest.raises(KeyboardInterrupt):
            _ = acquire(client, _PROJECT, _DATASET, owner="first")
    with pytest.raises(LeaseBusyError, match="owner unknown") as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="second")
    clear(client, refused.value.table_id, confirm_writer_stopped=True)
    check(client, acquire(client, _PROJECT, _DATASET, owner="third"))


def test_stale_clear_cannot_be_overwritten_by_late_owner_record(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    append = fake.FakeKeyedTable.append
    ids: list[str] = []

    def clear_before_append(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        if not ids:
            ids.append(table.resource_id)
            clear(client, table.resource_id, confirm_writer_stopped=True)
            next_lease = acquire(client, _PROJECT, _DATASET, owner="next")
            ids.append(next_lease.table_id)
        return append(table, rows)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", clear_before_append)
    with pytest.raises(LeaseError, match="released"):
        _ = acquire(client, _PROJECT, _DATASET, owner="old")
    with pytest.raises(LeaseBusyError) as refused:
        _ = acquire(client, _PROJECT, _DATASET, owner="third")
    assert refused.value.table_id == ids[-1]


def test_create_reply_lost_after_exclusive_creation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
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
        raise TimeoutError("lost reply")

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", lose_reply)
    holder = acquire(client, _PROJECT, _DATASET, owner="holder")
    check(client, holder)


@pytest.mark.parametrize("landed", [True, False])
def test_release_reply_lost(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, landed: bool
) -> None:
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
def test_numbered_lease_tables_are_hidden_but_store_tables_are_visible(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, reverse: bool
) -> None:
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
    assert not is_spiral_lease_table_name(lookalike)
    key_schema = pa.schema([pa.field("id", pa.int64())])
    for name in reversed(names) if reverse else names:
        assert not is_spiral_lease_table_name(name)
        data = client.project(_PROJECT).create_keyed_table(_DATASET, name, key_schema)
        with pytest.raises(LeaseError, match=data.resource_id):
            clear(client, data.resource_id, confirm_writer_stopped=True)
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
    first = acquire(client, _PROJECT, _DATASET, owner="first")
    release(client, first)
    second = acquire(client, _PROJECT, _DATASET, owner="second")
    clear(client, second.table_id, confirm_writer_stopped=True)
    third = acquire(client, _PROJECT, _DATASET, owner="third")
    assert [
        client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(i)).resource_id
        for i in range(1, 4)
    ] == [first.table_id, second.table_id, third.table_id]
    with pytest.raises(LeaseBusyError, match=third.table_id):
        _ = acquire(client, _PROJECT, _DATASET, owner="fourth")


def test_preexisting_table_with_generation_name_remains_accessible(
    client: fake.FakeClient,
) -> None:
    name = spiral_lease_table_name(1)
    table = client.project(_PROJECT).create_keyed_table(
        _DATASET, name, pa.schema([pa.field("id", pa.int64())])
    )
    with SpiralDBConnector(_PROJECT, dataset=_DATASET) as connector:
        assert connector.get_table_names() == [name]
        assert connector.lookup_table(name).key_columns == ["id"]
    with pytest.raises(LeaseError, match=table.resource_id):
        _ = acquire(client, _PROJECT, _DATASET, owner="writer")
    with pytest.raises(LeaseError, match=table.resource_id):
        clear(client, table.resource_id, confirm_writer_stopped=True)
    assert client.keyed_table_by_id(table.resource_id).version_id == table.version_id


def test_other_datasets_have_independent_leases(client: fake.FakeClient) -> None:
    first = acquire(client, _PROJECT, _DATASET, owner="first")
    second = acquire(client, _PROJECT, "other", owner="second")
    assert first.table_id != second.table_id
    check(client, first)
    check(client, second)


@pytest.mark.parametrize("late_create_wins", [False, True])
def test_create_that_arrives_after_timeout_never_grants_a_second_lease(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch, late_create_wins: bool
) -> None:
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


def test_generation_search_uses_logarithmic_probes(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    for _ in range(19):
        release(client, acquire(client, _PROJECT, _DATASET, owner="past"))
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
    current = acquire(client, _PROJECT, _DATASET, owner="current")
    assert len(probes) <= 11
    assert (
        client.keyed_table(_PROJECT, _DATASET, spiral_lease_table_name(20)).resource_id
        == current.table_id
    )


def test_lookup_error_never_licenses_creation(
    client: fake.FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unavailable(*_args: object) -> fake.FakeKeyedTable:
        raise fake.SpiralError("remote service returned an unknown error (status 404)")

    def never_create(*_args: object, **_kwargs: object) -> fake.FakeKeyedTable:
        pytest.fail("acquire attempted creation without a confirmed missing generation")

    monkeypatch.setattr(fake.FakeClient, "keyed_table", unavailable)
    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", never_create)
    with pytest.raises(fake.SpiralError, match="404"):
        _ = acquire(client, _PROJECT, _DATASET, owner="writer")
