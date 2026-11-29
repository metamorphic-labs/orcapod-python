## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** resolved
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

**Fix:** D47 places the temporary refusal where Orcapod builds the Python-to-Arrow value
converter for a native set. The check uses the element storage resolved during the normal
converter build. A registered logical type for the whole set owns its storage.
The existing converter cache retains the decision. The refusal surfaces when a Python
value is written, so Arrow reads and empty declarations keep their existing validation.
The conversion error directs writers to `list[T]`. ITL-1691 tracks the canonical
storage order.
