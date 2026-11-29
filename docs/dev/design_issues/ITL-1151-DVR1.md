## Dependencies and value hashing

### DVR1 — Dependency versions affected storage, hashing and CLI compatibility
**Status:** resolved
**Severity:** high
**Issue:** ITL-1151

Polars 2 removed arguments passed by the IPC value reader. Earlier Polars versions also
turned a null nested empty struct into a present empty struct. Starting with PyArrow 24,
dictionary insertion order can determine the order of inferred struct fields, which
changed pandas object-column hashes. The dependency floors also let the resolver select
an unbuildable NetworkX release and a Typer release that could not build the CLI.

**Fix:** Rechunk after reading Polars IPC and require Polars 1.40.0 or newer. Sort inferred
pandas struct fields by name in the hash input. Require NetworkX 2.6.3 and Typer 0.15.4
or newer.
