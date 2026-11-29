## Sources and tags as data

### TAD1 — Provisional tag copies after data-tags
**Status:** resolved
**Severity:** medium
**Issue:** ITL-1020

Data-tags cover the common case of using a tag's value in a computation.
Removing `tags_as_data` would break existing callers that copy tag values into
data columns. The transition from a plain tag to a data-tag still needs a design.

**Fix:** Keep `tags_as_data` provisional, with possible future removal, and warn
once per process per route on the first use of a non-empty mapping, including
when loading a saved job whose source stays unbound. When in doubt, start with
a data-tag or start with data and promote it later.
