## `src/orcapod/pipeline/job.py` — job execution graph identity

### PJCOLLISION1 — Equal steps in separate slots share one execution vertex
**Status:** open
**Severity:** high
**Issue:** ITL-1767

The capture graph keeps steps over different named source declarations. After those
slots are bound, a direct self-join and a two-slot join can compare equal as keys
in the execution graph, and a step below either join can do the same. Both steps
are visible in `job.nodes`, but only one receives current-run rows. Identical
unary pods over different slots bound to the same source have the same problem.

**Mitigation:** Job compilation refuses distinct steps that share an execution
vertex, even when no keys match or both steps already hold current results.
Step 3 of ITL-1559 refuses shared slot bindings and mixed direct and declared
source capture earlier. The ITL-1767 diagnostic still covers distinct steps
that would share an execution vertex after a job node's inputs change.
The follow-up is to let both steps run and read their rows independently.
