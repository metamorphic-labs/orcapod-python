# SpiralDB writer lease

Use exclusive keyed-table creation to claim a dataset's next numbered generation.
Find the newest generation by probing names at powers of two, then bisecting.
Keep generation tables in place so contenders that observed the same predecessor
try the same name. A contender that loses creation refuses once and advises
retry if the winner has already released.

Use the pinned SDK's keyed-table operations. Put a random claim token in the
key column name. Check that token after an uncertain create reply, including
a conflict response. The protocol assumes the service makes concurrent exclusive
creation atomic. Verify that with concurrent requests against live test tables
once a developer decides where those tables may be created.
Use separate keyed rows for owner details and
for the release marker. The release marker wins even when owner details arrive
late. An empty generation is held, including after a crash during acquisition.
If acquisition fails after confirming the claim, attempt to release it and
report the generation ID if release cannot be confirmed.

Expose acquire, check, release, and manual clear by immutable table ID in an
internal module. Reopen the exact resource for check and release, and report
uncertain operations without granting ownership. Require an operator to confirm
that the previous writer has stopped before clearing its generation. Job-run
integration is a later stage.

Use the existing fake SDK for deterministic races, partial failures, stale
handles, and independent datasets. Run the targeted tests, Ruff and
basedpyright, then open a PR against main and address CodeRabbit findings.

## Integration and recovery

Use `spiraldb_lease.acquire(client, project_id, dataset, owner=...)` before
issuing any store writes. Pass the returned lease to `check(client, lease)`
before writes and to `release(client, lease)` after all writes have finished.
Canonical numbered generation names are separate from record table names. If
an older table occupies a generation name without the lease key, acquisition
reports its table ID and leaves the table untouched. The connector reserves
numbered generation names for creation and lookup. The listing endpoint still
returns generations in its pages, and the connector skips them by name.

A refusal identifies the blocking table ID. To clear a stale lease, first stop
the previous writer and ensure all outstanding writes have settled. Then call
`spiraldb_lease.clear(client, project_id, dataset, table_id,
confirm_writer_stopped=True)` on the same service. Only the dataset's newest
generation can block acquisition, and only it can be cleared: `clear` finds it by
its reserved name (a table opened by ID has no name) and refuses, writing nothing,
any other table ID. Clearing a live writer can admit another writer while an earlier
write is still in flight. The lease has no time limit. Keep every generation
table, including released ones. Deleting a numbered generation by hand breaks
the contiguous sequence and can admit a second holder while a newer generation
is still held. Use clear by ID for stale leases.
