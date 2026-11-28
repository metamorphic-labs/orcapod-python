## `src/orcapod/core/nodes/`

### USC1 — Rewiring a node could leave downstream schemas and pipeline hashes stale
**Status:** resolved
**Severity:** high
**Issue:** ITL-1125

Assigning an upstream with a different schema could change the rewired node's output
schema while downstream nodes kept their previous schema predictions and pipeline hashes.
A stale pipeline hash still names the table for the old schema.

**Fix:** When every input's `output_schema()` is available without reading or hashing
rows, running a zero-row derivation, polling, or computing a pipeline hash, the live
setters compare the old and new input counts and multisets of declared schema pairs.
They compare tag fields, including system tags, and data fields by name, type and
nullability. Data meta fields and input order do not enter the comparison. The setters
read existing schema predictions and keep any new predictions local to the check.
A source whose system-tag schema hash has not been computed is unavailable to the
comparison. Assigning an upstream leaves that computation to an explicit schema read.
Arrow-backed streams provide a Python declaration after a schema read with system
tags. The comparison does not run Arrow conversion. A node's own output declaration
describes its prior wiring, so a self-reference is left to the run's cycle diagnostic.
A refusal preserves the wiring. Unavailable declarations and read-only
blueprints retain the previous setter behavior, including function nodes' one-input
requirement. An exception during a schema read makes the declaration unavailable
to the setter. Arrow widths that produce identical declarations are outside this check.
