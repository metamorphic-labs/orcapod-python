## `src/orcapod/semantic_types/universal_converter.py`

### NFK1 — A float32 or float16 dict key or set element loses an entry when a float is narrowed
**Status:** resolved
**Severity:** high
**Issue:** ITL-1591 (related: ITL-924, ITL-1613)

A Python float stored under a `float32` or `float16` type is narrowed without notice, and two
distinct floats can narrow to one stored value (`1e-50` and `2e-50` both become `0.0`). For
the keys of a dict and the elements of a set that lost an entry: a `DictSource` with an Arrow
`data_schema` whose column `k` is `large_list<struct<key: float, value: int64>>` stored
`{1e-50: 1, 2e-50: 2}` with two `0.0` keys, a set column `{1e-50, 2e-50}` was stored as
`[0.0, 0.0]` and read back `{0.0}`, and updating a datagram held as an Arrow table did the
same. No warning, no error.

**Fix:** developer decisions D16 and D25 (November 28, 2026): a declared type whose dict key
or set element is `float32` or `float16` is refused where it is declared, in a Python schema
or annotation and in an Arrow schema or table alike, at any nesting depth, by a check of
types that reads no value. One rule, `semantic_types/narrow_float_keys.py`
(`NarrowFloatKeyError`, an `InputValidationError`): the type converter applies it to every
dict and set type it builds (so a source's Python schema, a datagram's, a user-class field
and a function pod's declared inputs and outputs, when the pod is defined). The source
builder checks schemas at source ingestion. Explicit Arrow schemas are also checked before
source value conversion and when a datagram adds a column with a declared type. The
converter checks explicit Arrow declarations before converting Python rows and checks
plain Python set element types, including when no logical type registry is configured.
The Polars-backed sources keep the incoming Arrow declarations for the schema check
when importing arrays or streams, including Arrow-backed pandas columns passed in
column mappings at any depth, sequences and iterators. The check uses those declarations
and inferred Arrow fields before building the stream. The input data follows its usual
conversion path.
The saved-source resolver keeps input types when the rebuilt source matches its saved
pipeline hash. A narrow key in a changed input schema raises a declaration error during
job load. Schema readers preserve the types recorded in saved jobs, proxies and
blueprints, including legacy narrow float keys and elements. Public slot declarations
check any Arrow override and each explicitly declared Python role, including when the
other Python role comes from a bound stream.
A dict declaration uses the converter's dict shape
(`nested_storage.dict_entry_fields`) or an Arrow map. The check follows native container
elements and declared user-class fields. A custom logical type defines the meaning of
its own storage, including a sequence of structs with `key` and `value` fields.
Plain narrow-float columns, list
elements, struct fields and dict values remain accepted.

Open points: an Arrow-held datagram can still narrow two keys to one when updated with
Python floats. A raw `ArrowTableStream` still accepts the same Arrow type. Both APIs also
carry already-built operator results, including a list of structs whose fields happen to
be named `key` and `value`. Such a result has the same Arrow shape as a dict. An
Arrow-declared plain value can still narrow silently (ITL-1613).
