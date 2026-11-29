## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** resolved
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

**Fix:** The first Python set write through a native set converter checks the resolved
Arrow element storage. The existing converter cache retains that decision. A registered
whole-set encoder owns its storage. Empty declarations and Arrow reads keep the eager
validation and required nulls keep the original null error. An explicit Arrow schema
can identify native user-class set storage when a wrapped or cold Python annotation
cannot be resolved on an actual set write. The refusal directs writers to `list[T]`.
ITL-1691 tracks the canonical storage order.
