## `src/orcapod/logical_types/list_logical_type_factory.py` — set storage order

### SU1 — A set of struct-stored user classes needs a canonical order
**Status:** open
**Severity:** high
**Issue:** ITL-922

The stored order of a set of struct-stored user classes can follow the set's iteration
order, so equal sets can have different stored representations and row hashes.

Orcapod 0.4.0 refuses these sets at definition, including nested declarations, and directs
users to `list[T]`. The canonical storage order for these sets remains to be designed.
