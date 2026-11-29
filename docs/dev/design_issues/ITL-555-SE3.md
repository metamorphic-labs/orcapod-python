## `src/orcapod/side_effects.py`

### SE3 — Side-effect pods need a provisional contract in 0.4.0
**Status:** resolved
**Severity:** high
**Issue:** ITL-555

Freezing `SideEffectPod` in 0.4.0 would commit the release to its current identity,
delivery rules, and invocation log layout before the follow-up design is ready.

**Fix:** The November 28, 2026 decision (SE1) keeps the entire pod and its decorators
provisional in 0.4.0. This covers its identity, firing rule, `tdb` layout, and downstream
hashes. Constructing the pod or restoring its node from a saved job or blueprint warns
once per process, and golden cases that do either must declare the pod.
The follow-up decision also makes function pods that take the invocation context
provisional (see ITL-947, SL4).

ITL-947 tracks the design after 0.4.0: firing levels, one log row per arrival with its
delivery status, and coordination separate from the store that holds a lock from before
delivery until the outcome is recorded.
