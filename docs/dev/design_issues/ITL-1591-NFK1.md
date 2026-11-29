## `src/orcapod/semantic_types/universal_converter.py`

### NFK1 — Declared narrow-float dictionary keys and set elements can lose entries
**Status:** resolved
**Severity:** high
**Issue:** ITL-1591 (related: ITL-924, ITL-1613)

Two distinct Python floats can narrow to the same `float32` or `float16` value.
For example, `1e-50` and `2e-50` both become `0.0`. A dict or set read back from
that representation can have fewer entries than the original.

**Fix:** D41 selects fallback (b) for D16 and D25. At a Python declaration boundary,
`semantic_types/narrow_float_keys.py` raises `NarrowFloatKeyError` for a narrow-float
dict key or set element. It checks function pod inputs and outputs, source and
stream slot Python schemas, datagrams, and explicit schemas at public converter
entry points. Row construction and conversion use the existing schema without
running declaration validation. The check follows native container annotations
and stored fields of native user classes, including nested classes. It uses the
converter's write-side factory selection to identify the storage owner before a
codec is built. A custom registration owns its storage from its first declaration.
Plain narrow-float values, list elements and dict values remain supported.

**Known limitations:** Schema-free Python inference and Arrow input retain main's
behavior. Arrow tables, declared Arrow schemas, raw streams, saved schemas and
stored results can still carry these types. For example,
`Data({"id": 1}).with_columns({"k": pa.large_list(pa.struct([("key", pa.float32()), ("value", pa.int64())]))}, k={1e-50: 1, 2e-50: 2})`
stores two keys of `0.0` in Arrow. Reading that column with `as_dict()` raises
`RepeatedDictKeyError` (ITL-907). ITL-1693 tracks the Arrow-input follow-up.
