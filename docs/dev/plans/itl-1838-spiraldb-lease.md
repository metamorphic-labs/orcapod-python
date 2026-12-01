# SpiralDB writer lease

Use exclusive keyed-table creation to claim a dataset's next numbered generation.
Find the newest generation by probing names at powers of two, then bisecting.
Keep generation tables in place so contenders that observed the same predecessor
try the same name. A contender that loses creation refuses once, even if the
winner has already released.

Use the pinned SDK's keyed-table operations. Put a random claim token in the
key column name so exclusive creation establishes ownership atomically and a
lost create reply can be checked. Use separate keyed rows for owner details and
for the release marker. The release marker wins even when owner details arrive
late. An empty generation is held, including after a crash during acquisition.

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
reports its table ID and leaves the table untouched. Listing and direct lookup
use the key signature to hide lease tables and preserve those older tables.
The listing endpoint still returns generations in its pages. The connector
opens each numbered candidate to verify its key and drops confirmed leases
from the page results.

A refusal identifies the blocking table ID. To clear a stale lease, first stop
the previous writer and ensure all outstanding writes have settled. Then call
`spiraldb_lease.clear(client, table_id, confirm_writer_stopped=True)` on the same
service. Clearing a live writer can admit another writer while an earlier
write is still in flight. The lease has no time limit. Keep all generation
tables, including released ones, so generation discovery remains contiguous.
