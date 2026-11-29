## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** resolved
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

**Fix:** D47 places the temporary refusal where Orcapod builds the Python-to-Arrow value
converter for the set. The check inspects the element type without changing its
annotation or registering a type. The converter caches the decision for subsequent rows.
The error directs writers to `list[T]`, including in the warning when a saved source's
rebuild attempts the write. ITL-1691 tracks the canonical storage order.
