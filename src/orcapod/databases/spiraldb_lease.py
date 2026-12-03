"""Internal one-writer leases for writable SpiralDB databases.

Generation discovery requires a contiguous sequence: one listing of the dataset gives
where it ends, confirmed by opening that generation and the next ones by name. Deleting a generation
table by hand can admit a second holder while a newer generation is still
held. Keep every generation table and use ``clear`` by ID to release a stale
newest generation.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Protocol, cast
from uuid import uuid4

import pyarrow as pa

from orcapod.databases import spiraldb_connector as sdk
from orcapod.databases.store_table_names import (
    SPIRAL_LEASE_KEY_PREFIX,
    is_spiral_lease_table_name,
    spiral_lease_key_column,
    spiral_lease_table_name,
)
from orcapod.errors import OrcapodDatabaseError

_CLAIM = "claim"
_RELEASED = "released"


class _Scan(Protocol):
    """The SDK scan interface used to read lease rows."""

    def to_table(self) -> pa.Table:
        """Read the scan as Arrow."""
        ...


class _KeyedTable(Protocol):
    """The SDK snapshot operations used by the lease."""

    @property
    def resource_id(self) -> str:
        """Return the immutable table ID."""
        ...

    @property
    def key_columns(self) -> tuple[str, ...]:
        """Return the ordered primary-key names."""
        ...

    @property
    def version_id(self) -> object:
        """Return the snapshot's version."""
        ...

    def scan(self, *, limit: int) -> _Scan:
        """Plan a scan of the lease rows."""
        ...

    def append(self, data: pa.Table, /) -> _KeyedTable:
        """Publish a keyed row and return a new snapshot."""
        ...


class _Project(Protocol):
    """The SDK project operation used to claim a generation."""

    def create_keyed_table(
        self, dataset: str, name: str, key_schema: pa.Schema, /, *, exist_ok: bool
    ) -> _KeyedTable:
        """Create a keyed table."""
        ...


class _Client(Protocol):
    """The SDK client operations used by the lease."""

    def project(self, id: str, /) -> _Project:
        """Select a project."""
        ...

    def keyed_table(self, project: str, dataset: str, name: str, /) -> _KeyedTable:
        """Open the latest table snapshot by name."""
        ...

    def keyed_table_by_id(self, table_id: str, /) -> _KeyedTable:
        """Open the latest table snapshot by immutable ID."""
        ...


class LeaseError(OrcapodDatabaseError):
    """A writer lease operation could not be completed or verified."""


class LeaseBusyError(LeaseError):
    """Another claim took the generation this writer needs.

    Attributes:
        table_id: Immutable ID of the conflicting generation.
    """

    table_id: str

    def __init__(
        self,
        project_id: str,
        dataset: str,
        table_id: str,
        owner: str | None,
        *,
        released: bool = False,
    ) -> None:
        """Identify the conflicting generation and explain how to proceed.

        Args:
            project_id: Project containing the dataset.
            dataset: Dataset where acquisition was refused.
            table_id: Immutable ID of the conflicting generation.
            owner: Owner details if recorded.
            released: Whether the conflicting generation has already been released.
        """
        self.table_id = table_id
        description = f"owner {owner!r}" if owner is not None else "owner unknown"
        how_to_clear = (
            f"spiraldb_lease.clear(client, {project_id!r}, {dataset!r}, {table_id!r}, "
            "confirm_writer_stopped=True)"
        )
        conflict = f"SpiralDB dataset {dataset!r} has a conflicting writer lease"
        recovery = (
            "The conflicting lease was released. Retry acquisition."
            if released
            else (
                "If the lease is stale, confirm that the writer has stopped and all "
                f"its pending writes have settled, then call {how_to_clear}."
            )
        )
        super().__init__(
            f"{conflict} ({description}, table ID {table_id!r}). {recovery}"
        )


class LeaseChangedError(LeaseBusyError):
    """Another writer took the dataset's writer lease while a run read the dataset.

    A run reads before it claims the lease, at its first write (ITL-1900): it observed
    the newest lease generation when it started (``observe``) and claims only if no
    writer took or released a lease since, so nothing it read of this dataset can have
    changed. The write is refused, with nothing written to the dataset by it, and the
    run is run again.

    Attributes:
        table_id: Immutable ID of the newest generation found at the claim (``""``
            when the dataset has none).
    """

    def __init__(self, project_id: str, dataset: str, table_id: str) -> None:
        """Explain that the dataset changed during the run and how to proceed.

        Args:
            project_id: Project containing the dataset.
            dataset: Dataset where the claim was refused.
            table_id: Immutable ID of the newest generation found.
        """
        self.table_id = table_id
        LeaseError.__init__(
            self,
            f"The writer lease of SpiralDB dataset {project_id}/{dataset} changed "
            "since this run started reading it: another writer took the lease and may "
            "have written the dataset, so what the run read may be out of date. This "
            "write was refused and wrote nothing to the dataset (rows the run wrote to "
            "other datasets stay stored). Run again.",
        )


@dataclass(frozen=True)
class Observed:
    """The newest writer lease generation of a dataset as a run found it when it
    started (``observe``).

    Attributes:
        generation: The newest generation's number, 0 when there is none.
        version: The version of its latest snapshot then; ``None`` without one.
        tables: The dataset's other tables, names by table id, as the listing the
            observation made showed them: the run's first view of the dataset;
            ``None`` when the listing failed and the generation was found by name.
    """

    generation: int
    version: str | None
    tables: dict[str, str] | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Lease:
    """A claim on one immutable generation table, held in the acquiring process."""

    table_id: str
    key: str
    pid: int


@dataclass(frozen=True)
class _State:
    """Owner information and the independent release marker."""

    owner: str | None
    released: bool


def _open(
    client: _Client, project_id: str, dataset: str, generation: int
) -> _KeyedTable | None:
    """Open the latest snapshot of a generation by name."""
    return cast(
        "_KeyedTable | None",
        sdk._open_keyed_table(
            client, project_id, dataset, spiral_lease_table_name(generation)
        ),
    )


def _newest(
    client: _Client, project_id: str, dataset: str, listed: set[str] | None = None
) -> tuple[int, _KeyedTable | None]:
    """Return the end of the contiguous generation sequence and its latest snapshot.

    One listing of the dataset gives a starting point: the end of the run of listed
    generations from 1. That generation is opened by name, and the next ones are opened
    by name while they exist, so a listing that lags the service still ends at the
    newest generation. A listed generation that does not open falls back to the search
    by name alone (``_search``). ``listed``, when given, holds the generation names of
    a listing the caller just made.
    """
    if listed is None:
        listed = sdk._list_lease_generations(client, project_id, dataset)
    start = 0
    while spiral_lease_table_name(start + 1) in listed:
        start += 1
    newest = None
    if start > 0:
        newest = _open(client, project_id, dataset, start)
        if newest is None:
            return _search(client, project_id, dataset)
    while (table := _open(client, project_id, dataset, start + 1)) is not None:
        start, newest = start + 1, table
    return start, newest


def _search(
    client: _Client, project_id: str, dataset: str
) -> tuple[int, _KeyedTable | None]:
    """Bracket the end of the contiguous generation sequence by name, then bisect."""
    low, high = 0, 1
    newest = None
    while (table := _open(client, project_id, dataset, high)) is not None:
        low, newest = high, table
        high *= 2
    while high - low > 1:
        mid = (low + high) // 2
        table = _open(client, project_id, dataset, mid)
        if table is None:
            high = mid
        else:
            low, newest = mid, table
    return low, newest


def _key(table: _KeyedTable) -> str:
    """Validate the reserved primary key before reading or mutating a lease."""
    key = spiral_lease_key_column(table.key_columns)
    if key is None:
        raise LeaseError(
            f"SpiralDB table ID {table.resource_id!r} lacks the expected lease key"
        )
    return key


def _state(table: _KeyedTable, key: str) -> _State:
    """Read the two possible states from a snapshot, including a bare claim."""
    owner = None
    released = False
    rows = cast("list[dict[str, object]]", table.scan(limit=3).to_table().to_pylist())
    for row in rows:
        if row[key] == _CLAIM and isinstance(recorded_owner := row.get("owner"), str):
            owner = recorded_owner
        elif row[key] == _RELEASED:
            released = True
        else:
            raise LeaseError(
                f"Invalid lease state in SpiralDB table ID {table.resource_id!r}"
            )
    return _State(owner, released)


def _row(
    key: str, state: str, owner: str | None = None, started_at: str | None = None
) -> pa.Table:
    """Make one keyed write for a claim or release."""
    schema = pa.schema(
        [
            pa.field(key, pa.large_string(), nullable=False),
            pa.field("owner", pa.large_string()),
            pa.field("started_at", pa.large_string()),
        ]
    )
    return pa.Table.from_arrays(
        [pa.array([value], pa.large_string()) for value in (state, owner, started_at)],
        schema=schema,
    )


def _claim_generation(
    client: _Client, project_id: str, dataset: str, generation: int, key: str
) -> _KeyedTable:
    """Make one exclusive create attempt and reconcile a lost reply by token.

    Any exit other than returning the caller's claim, by an error or an
    interruption at any step (the create, a lost-reply lookup, the token check),
    releases the generation after a fresh lookup by name, and only if that table
    carries the caller's token. Another writer's claim is left untouched.
    """
    try:
        return _create_and_verify(client, project_id, dataset, generation, key)
    except BaseException as exc:
        _release_if_claimed(client, project_id, dataset, generation, key, exc)
        raise


def _create_and_verify(
    client: _Client, project_id: str, dataset: str, generation: int, key: str
) -> _KeyedTable:
    """Create the generation exclusively and confirm it carries the caller's token."""
    name = spiral_lease_table_name(generation)
    key_schema = pa.schema([pa.field(key, pa.large_string(), nullable=False)])
    try:
        claimed = cast(
            "_KeyedTable",
            sdk._create_keyed_table(
                client, project_id, dataset, name, key_schema, exist_ok=False
            ),
        )
    except Exception as exc:
        location = f"dataset {dataset!r} at generation {generation}"
        recovery = "Inspect that generation before clearing it by ID."
        uncertain = LeaseError(
            f"Could not confirm writer lease creation in {location}. {recovery}"
        )
        try:
            found = _open(client, project_id, dataset, generation)
        except Exception as lookup_error:
            uncertain.add_note(f"Generation lookup also failed: {lookup_error}")
            raise uncertain from exc
        if found is None:
            raise uncertain from exc
        found_key = _key(found)
        if found_key == key:
            return found
        state = _state(found, found_key)
        raise LeaseBusyError(
            project_id, dataset, found.resource_id, state.owner, released=state.released
        ) from exc
    if _key(claimed) != key:
        raise LeaseError(f"Unexpected claim token in table ID {claimed.resource_id!r}")
    return claimed


def _release_if_claimed(
    client: _Client,
    project_id: str,
    dataset: str,
    generation: int,
    key: str,
    interrupted: BaseException,
) -> None:
    """Release the generation if a fresh lookup shows the caller's token.

    Used when claiming a generation stops before the claim is returned. A generation that
    carries another token is left untouched. A failure of this cleanup is noted on
    ``interrupted``, which the caller re-raises.
    """
    claimed_id: str | None = None
    try:
        found = _open(client, project_id, dataset, generation)
        if found is not None and spiral_lease_key_column(found.key_columns) == key:
            claimed_id = found.resource_id
            _write_release(client, found, key)
    except BaseException as cleanup_error:
        where = (
            f"writer lease table ID {claimed_id!r}"
            if claimed_id is not None
            else f"generation {generation}"
        )
        interrupted.add_note(
            f"Reconciling interrupted writer lease creation ({where}) also "
            f"failed: {cleanup_error!r}"
        )


def observe(client: _Client, project_id: str, dataset: str) -> Observed:
    """Find the newest writer lease generation of a dataset and its snapshot version,
    without reading its state: a run that claims later gives it to ``acquire``.

    Args:
        client: SDK client used for the lease.
        project_id: Project containing the dataset.
        dataset: The dataset.

    Returns:
        What was found, with the dataset's other tables from the same listing. A
        listing that fails leaves the generation to the search by name alone, with no
        tables: the observation only finds where the claim starts, and the claim's
        exclusive create and verification are the same either way.
    """
    try:
        listing = sdk._list_dataset_for_lease(client, project_id, dataset)
    except Exception:  # noqa: BLE001  # any listing failure: the name search remains
        generation, latest = _search(client, project_id, dataset)
        return Observed(generation, None if latest is None else str(latest.version_id))
    generations = {n for n in listing.values() if is_spiral_lease_table_name(n)}
    generation, latest = _newest(client, project_id, dataset, generations)
    return Observed(
        generation,
        None if latest is None else str(latest.version_id),
        {i: n for i, n in listing.items() if not is_spiral_lease_table_name(n)},
    )


def _observed_still_newest(
    client: _Client, project_id: str, dataset: str, expected: Observed
) -> tuple[bool, _KeyedTable | None]:
    """Whether the observed generation is still the newest, at the observed version,
    with its snapshot now: opened by name, and the next generation probed by name
    (no listing). A newer generation is a change, whatever else."""
    latest = None
    if expected.generation > 0:
        latest = _open(client, project_id, dataset, expected.generation)
        if latest is None or str(latest.version_id) != expected.version:
            return False, latest
    elif expected.version is not None:
        return False, None
    if _open(client, project_id, dataset, expected.generation + 1) is not None:
        return False, latest
    return True, latest


def acquire(
    client: _Client,
    project_id: str,
    dataset: str,
    *,
    owner: str,
    on_claim: Callable[[Lease], None] | None = None,
    expected: Observed | None = None,
) -> Lease:
    """Claim a dataset for one writer or raise before any database data can be written.

    Args:
        client: SDK client used for the lease.
        project_id: Project containing the dataset.
        dataset: Dataset to claim.
        owner: Operator-visible description of the writer.
        on_claim: Optional: given the lease once its claim is verified, inside the
            guard: if it raises or is interrupted, the claim is released before the
            error propagates. A caller records the lease for its own cleanup there, so
            no point after the verified claim leaves it unrecorded and unreleased.
        expected: Optional: the newest generation as the caller observed it before it
            read the dataset (``observe``). If another generation is the newest now,
            or the same one at another snapshot version (its writer released it, or a
            writer took the lease meanwhile), nothing is claimed.

    Returns:
        The verified lease for this process.

    Raises:
        LeaseChangedError: If ``expected`` is not what the dataset's newest
            generation is now.
        LeaseBusyError: If another claim prevents acquisition.
        LeaseError: If the claim or its state cannot be verified.
        TimeoutError: If the generation lookup before the claim (a listing of the
            dataset and opens by name), or a state read of a generation, times out. Other SDK errors from those calls also
            propagate unchanged. A failed create and a failed reopen by ID are
            wrapped as ``LeaseError``. After claiming,
            acquisition attempts release before re-raising. The one unguarded point
            is between the claim's return and its assignment: an interruption there
            leaves the generation held until it is cleared.
    """
    if expected is None:
        generation, latest = _newest(client, project_id, dataset)
    else:
        # From the observed generation, without listing again: a newer generation, or
        # a newer snapshot of it, means another writer took a lease since.
        unchanged, latest = _observed_still_newest(
            client, project_id, dataset, expected
        )
        if not unchanged:
            raise LeaseChangedError(
                project_id, dataset, "" if latest is None else latest.resource_id
            )
        generation = expected.generation
    if latest is not None:
        state = _state(latest, _key(latest))
        if not state.released:
            raise LeaseBusyError(project_id, dataset, latest.resource_id, state.owner)

    key = f"{SPIRAL_LEASE_KEY_PREFIX}{uuid4().hex}"
    row = _row(key, _CLAIM, owner, datetime.now(timezone.utc).isoformat())
    claimed: _KeyedTable | None = None
    # Once the claim is confirmed as this caller's, every exit but a verified lease
    # releases it. Owner details and release are different keys, so an operator's
    # release survives even if the owner write publishes after it.
    try:
        claimed = _claim_generation(client, project_id, dataset, generation + 1, key)
        lease = Lease(claimed.resource_id, key, os.getpid())
        try:
            _ = claimed.append(row)
        except Exception as exc:
            try:
                check(client, lease)
            except Exception as verification_error:
                verification_error.add_note(
                    f"Writing lease owner details also failed: {exc}"
                )
                raise
        else:
            check(client, lease)
        if on_claim is not None:
            on_claim(lease)
    except BaseException as exc:
        if claimed is None:
            raise
        # The claim token was verified and no database writes could start. The release
        # row can be written even if reading the current lease state failed.
        try:
            _write_release(client, claimed, key)
        except BaseException as cleanup_error:
            exc.add_note(
                f"Releasing the failed acquisition also failed (writer lease table ID "
                f"{claimed.resource_id!r}): {cleanup_error!r}"
            )
        raise
    return lease


def _held_table(client: _Client, lease: Lease) -> _KeyedTable:
    """Reopen the lease by ID and verify that it belongs to this process and token."""
    sdk.require_same_process(lease.pid)
    try:
        table = cast("_KeyedTable", sdk._open_keyed_table_by_id(client, lease.table_id))
    except Exception as exc:
        raise LeaseError(
            f"Could not reopen SpiralDB lease table ID {lease.table_id!r}"
        ) from exc
    if table.resource_id != lease.table_id or _key(table) != lease.key:
        raise LeaseError(f"SpiralDB lease table ID {lease.table_id!r} changed identity")
    return table


def check(client: _Client, lease: Lease) -> None:
    """Verify a claim immediately before use.

    Args:
        client: SDK client for the service that issued the lease.
        lease: Claim returned by ``acquire``.

    Raises:
        LeaseError: If the lease is released, lacks an owner, or changed identity.
        RuntimeError: If the lease belongs to a different process.
    """
    table = _held_table(client, lease)
    state = _state(table, lease.key)
    if state.released:
        raise LeaseError(f"SpiralDB lease table ID {lease.table_id!r} was released")
    if state.owner is None:
        raise LeaseError(
            f"SpiralDB lease table ID {lease.table_id!r} has no owner record"
        )


def _write_release(client: _Client, table: _KeyedTable, key: str) -> None:
    """Upsert the release marker and settle ambiguous replies by the exact ID."""
    table_id = table.resource_id
    try:
        _ = table.append(_row(key, _RELEASED))
    except Exception as exc:
        try:
            latest = cast("_KeyedTable", sdk._open_keyed_table_by_id(client, table_id))
            if (
                latest.resource_id == table_id
                and _key(latest) == key
                and _state(latest, key).released
            ):
                return
        except Exception as lookup_error:
            exc.add_note(f"Lease release verification also failed: {lookup_error}")
        raise LeaseError(
            f"Could not confirm release of SpiralDB lease table ID {table_id!r}"
        ) from exc


def _mark_released(client: _Client, table: _KeyedTable, key: str) -> None:
    """Write a release marker if this snapshot does not already show one."""
    try:
        released = _state(table, key).released
    except LeaseError:
        raise
    except Exception as exc:
        raise LeaseError(
            f"Could not read the state of SpiralDB lease table ID {table.resource_id!r}"
        ) from exc
    if not released:
        _write_release(client, table, key)


def release(client: _Client, lease: Lease) -> None:
    """Release exactly this claim after the writer and all pending writes have stopped.

    Args:
        client: SDK client for the service that issued the lease.
        lease: Claim returned by ``acquire``.

    Raises:
        LeaseError: If the claim's identity or release cannot be verified.
        RuntimeError: If the lease belongs to a different process.
    """
    # The table ID and claim key identify this generation. Upserting the
    # same release marker again leaves the owner and release state intact.
    _write_release(client, _held_table(client, lease), lease.key)


def clear(
    client: _Client,
    project_id: str,
    dataset: str,
    table_id: str,
    *,
    confirm_writer_stopped: bool,
) -> None:
    """Manually release a stale newest generation, named by its immutable table ID.

    Only the newest generation of a dataset can block acquisition, so only it can be
    cleared. It is found by its reserved name, which proves that the table is a lease
    generation (a table opened by ID has no name); a table ID that is not the newest
    generation of the dataset is refused and nothing is written.

    Args:
        client: SDK client for the service holding the generation table.
        project_id: Project containing the dataset.
        dataset: Dataset reported in the refusal.
        table_id: Immutable ID reported in the refusal.
        confirm_writer_stopped: Whether the previous writer and all pending
            writes have stopped.

    Raises:
        ValueError: If the operator did not confirm the writer has stopped.
        LeaseError: If the table is not the dataset's newest generation, or the
            generation's identity, state or release cannot be verified.
    """
    if confirm_writer_stopped is not True:
        raise ValueError(
            "Confirm that the writer has stopped and all its pending writes have "
            "settled before clearing its lease"
        )
    try:
        _, newest = _newest(client, project_id, dataset)
    except Exception as exc:
        raise LeaseError(
            f"Could not look up the writer lease generations of SpiralDB dataset "
            f"{dataset!r} to verify table ID {table_id!r}"
        ) from exc
    if newest is None or newest.resource_id != table_id:
        raise LeaseError(
            f"SpiralDB table ID {table_id!r} is not the newest writer lease "
            f"generation of dataset {dataset!r}; nothing was cleared"
        )
    _mark_released(client, newest, _key(newest))
