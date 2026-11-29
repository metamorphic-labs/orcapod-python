## `src/orcapod/core/function_pod.py`

### FDC1 — Function pods and their data functions used different data contexts
**Status:** resolved
**Severity:** high
**Issue:** ITL-1753

`FunctionPod.from_fn` passed its context only to the pod, while the decorator passed
it only to the data function. That split could use the wrong type converter and
hashers for signatures, schemas, and result identities.

**Fix:** Forward the context when building the data function, have the pod inherit
it, and reject an explicit mismatch at construction. Carry the context through
function loaders, output streams, and cached result reads.
