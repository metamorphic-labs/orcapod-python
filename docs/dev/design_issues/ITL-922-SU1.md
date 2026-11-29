## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** resolved
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

**Fix:** The native set converter checks the resolved Arrow destination after the
original encoder validates the elements. The converter caches the refusal decision for
resolved plans. A registered whole-set encoder owns its storage. Empty declarations
and Arrow reads keep their original behavior. For a cold or wrapped annotation that
fails eager resolution, a matching native Arrow destination and actual instances identify
the write to refuse. The refusal directs writers to `list[T]`. ITL-1691 tracks the
canonical storage order.

With a cold converter and a matching explicit native Arrow schema, a required
`set[PlainPoint]` containing `PlainPoint(1)` and `None` raises
`UserClassSetNotStorableError` in place of the eager schema-resolution `ValueError`
(ITL-1754).
