## `src/orcapod/side_effects.py`

### SL1 — Side-effect completions need a reproducible entry id
**Status:** resolved
**Severity:** high
**Issue:** ITL-947

The invocation log kept only an opaque entry id, so its rows could not be matched by
tags or attributed to a writer when several nodes shared a table.

**Fix:** The `tdb_v1` layout stores the entry-id preimage, the writer's labelled
content hash, and the run, recording time and data context. The entry id stays the
completion key. The input data hash uses the function pipeline table's nullable Arrow
field, so the stored preimage hashes directly to the historical key.
