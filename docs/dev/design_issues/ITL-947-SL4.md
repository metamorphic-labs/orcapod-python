## `src/orcapod/core/function_pod.py` — function pod identity

### SL4 — Context-taking function pods need their own stored table arrangement
**Status:** open
**Severity:** high
**Issue:** ITL-947

Function pods configured with an invocation context can perform an external action.
Their current identity, firing rule, and result and pipeline storage should remain
provisional in 0.4.0, including every hash downstream.

The November 29, 2026 decision applies the shared provisional pod warning to construction
and saved graph loading. Golden cases that depend on these pods must declare them. The
table arrangement is still to be designed alongside the side-effect pod's tables.
