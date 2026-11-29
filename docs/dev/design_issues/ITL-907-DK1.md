## `src/orcapod/semantic_types/universal_converter.py`

### DK1 — A stored dict with a repeated key was read as a dict that lost an entry
**Status:** resolved
**Severity:** critical
**Issue:** ITL-907

A `dict[K, V]` column is stored as a list of key/value structs. A table built outside
Orcapod can hold a cell with one key twice (`[{key: 'a', value: 1}, {key: 'a', value: 2}]`).
`ArrowTableSource` accepted it; the table and its hash held both entries, while `as_dict()`
returned `{'a': 2}` and a function pod reading the column received a dict that had silently
lost an entry. An explicit storage type can also cause distinct Python keys to store as one key.

**Fix:** Both refusals (developer, November 28, 2026). Which Arrow type is a dict has one
definition for bare Arrow types, `UniversalTypeConverter.dict_entry_fields`. Sources
follow declared logical types through native containers and user-class fields and check
dicts at the table-to-stream boundary (`source_stream`). That covers eager tables,
polling and SpiralDB batches, and cached or derived rows. The check uses Arrow values
when storage equality matches Python equality, and decoded keys otherwise. The Python
dict reader also refuses repeats on raw streams. Both raise `RepeatedDictKeyError`
with the key and column. Stored layouts and hashes are unchanged.
