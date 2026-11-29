## `src/orcapod/semantic_types/canonical_order.py` — dict and set values in canonical order

### DO2 — Sets of logical elements used representation text as a fallback order
**Status:** resolved
**Severity:** medium
**Issue:** ITL-922

Struct storage fell back to representation-text order, which put a field with
`10` before `2`. NaNs and distinct instances with equal declared fields could
enter storage. A scalar-stored logical type could also admit NaNs and equal
storage values.

**Fix:** Apply canonical order to struct-stored elements after Arrow coercion.
Sort the struct fields in declared order and use a lexicographic key for each
list field. Sort nested dict keys and set items in their own declared storage
types before comparing the enclosing elements. Check adjacent sorted values
for duplicates within each set. Multi-row table conversion encodes and sorts
each set column in one pass, including sets nested in lists and user classes.
Small sets with flat exact keys compare the coerced Arrow values without
constructing a sort table. Direct structural-dictionary reads pass Python
storage values to each logical decoder.
Function iteration checks the coerced storage keys for NaNs and duplicates
without sorting the row, including when a list or class wraps the set. Both
function iteration and table assembly compare Arrow map storage as entry lists.
Function table assembly carries the typed source-info columns directly from
the rows so it can encode and order the payload once per column. Rows without
tokens stay aligned with rows that carry them. A custom table writer still
validates function output through the supplied writer.
An explicit Arrow schema override compares its retained fields in the user
class's declared order after coercing them to their target Arrow types. A
list-view override carries the Arrow values into the view at their stored
precision.
Columns omitted by an Arrow schema override are skipped during checked-set
writes, including when the override has no fields.
Explicit native writes reuse converters by Python type, even when Arrow
schema metadata changes between writes.
Sets of other logical types keep their native sort. For user-defined scalar
storage, one Arrow pass per table column rejects NaNs and duplicate stored
values. The same ordering rules apply to classes rebuilt from metadata.
Directly constructed set codecs validate even without a set registry entry.
The conversion boundary supplies the column name. Rebuilding sets of user
classes can change affected row hashes.
