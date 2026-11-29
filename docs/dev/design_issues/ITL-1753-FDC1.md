## `src/orcapod/core/function_pod.py`

### FDC1 — Function pods and their data functions used different data contexts
**Status:** resolved
**Severity:** high
**Issue:** ITL-1753

`FunctionPod.from_fn` passed its context only to the pod. The resulting data function
used the default type converter and hashers for signatures, schemas, and result identities.

**Fix:** Forward the context when building the data function, including through
`side_effect_function_pod`. Preserve the live context through job compilation,
execution, and cached result reads.
