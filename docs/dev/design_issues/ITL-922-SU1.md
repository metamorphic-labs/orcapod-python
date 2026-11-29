## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** resolved
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

**Fix:** D47 places the temporary refusal where Orcapod builds the Python-to-Arrow value
converter for the set. The check uses the resolved element type, and the converter caches
its decision for subsequent rows. The error directs writers to `list[T]`. Definitions and
reads of stored data still work. ITL-1691 tracks the canonical storage order.
