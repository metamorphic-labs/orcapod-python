# ITL-2213: `Constant`, a provisional source of one row

Status: revised for the developer decisions of December 10, 2026:
CONSTANT-ALWAYS-NAMED, CONSTANT-NEG-ZERO (as revised: no bit rewrite),
CONSTANT-NONFINITE, no interning (supersedes CONSTANT-SHARED) and the record-id wording.
They replace the earlier default-id and sharing design. A `Constant` is always named, and
one object is built once and reused.

## Purpose

A function pod sometimes needs a value that is the same for every row: a threshold, a
mode, a scale. `Constant` is a named source of exactly one row that holds such values,
so the value enters the pipeline as data, with its own source id, provenance and row
hash:

```python
pod(images, Constant("params", threshold=0.5, mode="fast"))
pod(images, Constant("params", {"threshold": 0.5, "source_id": "abc"}))
```

The pod's automatic join of `images` with a source that has no tag column is a cross
product, so every row of `images` receives the values, and the automatic
`SelectDataColumns` drops what the function does not take. Joins and pods need no new
code.

## Shape

- One row. No tag column. One data column per value, in **name order**: the order the
  values are given in is not kept (as for `AddTags`, ITL-1269), so the table, the record
  id, the source-info tokens and every hash are the same for any keyword or mapping
  order.
- Each column's type is the value's exact Python type mapped by the data context's type
  converter: `bool` to `bool`, `int` to `int64`, `float` to `double`, `str` to
  `large_string`, `bytes` to `large_binary`. Every column is **non-nullable**.
- No data-tags (there are no tags); `tag_only_columns` does not apply and is not taken.

## Construction

```python
class Constant(RootSource):
    def __init__(self, name, mapping=None, /, **values): ...
```

- **The name is required**, the first positional argument (positional only). It is the
  source's name: the source id is `constant_v1:<name>` (`source_ids.build_source_id`),
  and the job slot is the name. It is checked as every given source name is
  (`require_source_name`; `SourceNameWarning` for a name shaped like an id). There is no
  `source_id` keyword, no unnamed `Constant` and no default id.
- Values are given either as keywords or as one positional mapping (`Mapping[str,
  value]`), never both (`TypeError`). Every keyword is a value, so `source_id=` or
  `name=` is a column. The mapping form is for names a keyword cannot spell.
- **No value: refused** (`ValueError("Constant: no value given")`), also for an empty
  mapping.
- **Names**: a column name must be a non-empty `str` (`TypeError` / `ValueError`),
  checked by the rules every source uses: `require_source_column_names` (the reserved `_`
  prefix, `ReservedColumnNameError`) and `schema_utils.require_names_without_separator`
  (`::`).
- **Values**: exactly `bool`, `int`, `float`, `str` or `bytes`, checked by the rule
  `AddTags` uses (`core/constant_values.py`: `checked_constant_value`): exact type, no
  subclass other than `bool`; `int` in the `int64` range. Errors name the column
  (`Constant: value 'threshold': ...`). `None`, `Decimal`, `datetime`, `date`, lists, a
  `str` subclass and every other type are refused.
- **Every float is accepted**, `-0.0`, NaN (any payload), `inf` and `-inf` included
  (CONSTANT-NEG-ZERO, CONSTANT-NONFINITE; `checked_constant_value(...,
  allow_non_finite=True)`; `AddTags` still refuses NaN and infinities). A value is held
  and stored **as given**: no bit is rewritten. Identity is the record id and the table
  hash, which follow Orcapod's float rule: `-0.0` and `0.0` give one record id and one
  content hash, and so do NaNs of any payload. `inf` and `-inf` are two values.
- No `label`, `data_context` or `config` arguments: a `Constant` uses the default data
  context.

## Identity

Built through `SourceStreamBuilder` from the one-row values table:

- `SOURCE_KIND = "constant"`, `SOURCE_VERSION = 1`: the id is `constant_v1:<name>`.
- **Record id**: an opaque identifier string derived from the labelled `arrow_v1` hash of
  the one-row values table (its names, Arrow types and values), in its `to_string()`
  form, `arrow_v1:<hex>`. Like every record id it is never treated as a hash of anything
  (the reworded record-id rule in CLAUDE.md and `.zed/rules`). Built in
  `stream_builder` as a record-id policy (`build(..., record_ids_from_values=True)`,
  `stream_builder.value_row_identifiers`), as the derived source's lineage fold is a
  policy of its own. The table hash does not depend on column order. So `True`, `1` and
  `1.0` give three record ids, and another value under one name gives another record
  id, so other entry ids downstream. The record id holds no source id. The site is
  listed in the hash site inventory (`docs/reference/hashing.md`).
- **Content hash**: the root source recipe, the source id, the Arrow schema identity and
  the key columns `()`, plus the record-id policy marker
  `("record_id_policy", "row_values")` (`stream_builder.RECORD_ID_POLICY_ROW_VALUES`),
  so a cache kept under the hash never mixes rows of another policy. The **value is not
  in it**: the content hash is an address. The value enters every row's record id and
  data hash, so a function's memoized results stay correct when the value changes under
  one name.
- **Pipeline hash**: the Arrow schema identity (names and types), as for every source.
- `TABLE_IS_ROWS = True`: the sync and async orchestrators take the table route.
- It is a job slot like any source, named by its name, so
  `job.bind({"params": Constant("params", threshold=2.0)})` gives the slot another value,
  and the next `job.run()` computes every row again; binding back the first value and
  calling `job.run()` serves its rows from the stored results (the same record ids, so the same entries). Bind's existing check
  requires the same column names and types.

## Provisional

Listed in `PROVISIONAL_SOURCES` (`"Constant": "ITL-2213"`), `PROVISIONAL = True`;
building one warns `ProvisionalHashWarning` once per process and identity reads note the
use. Everything downstream of a `Constant` is outside the 0.4.0 freeze. No golden entry
exists or is added.

## One object per Constant: build once, reuse

There is no interning (developer decision, December 10, 2026, superseding
CONSTANT-SHARED): every construction builds a new object. Until ITL-1553 relaxes the
one-source-object-per-hash rule, users build a `Constant` once and reuse the object. Two
`Constant`s built separately with one name are two objects for one source id, which a
job refuses by the existing rule (`InconsistentSourceError`), whatever their values
(equal values too; with values of another type the two have different schemas, refused
by the same error). One instance used by several steps is one source. No weak map, lock,
frozen setters or copy overrides.

## Saved config

```python
{
    "source_type": "constant",
    "values": [{"name": "mode", "type": "str", "value": "fast"},
               {"name": "threshold", "type": "float", "value": 0.5}],
    "source_name": "params", "source_name_given": True, "source_version": 1,
    ...identity fields (`_identity_config`)...
}
```

The config holds the name and the values, in name order, each with its type token; a
`bytes` value as hex text, a NaN or infinite float as `{"float": "nan" | "inf" |
"-inf"}`, exactly as `Condition` saves one (`types/float_values.non_finite_float_config`
and `non_finite_float_from_config`, the writer and reader pair moved out of
`types/condition.py` so both share one copy; a NaN's payload is not kept; `-0.0` is saved
as `-0.0`). `from_config` rebuilds through the constructor, `Constant(name, values)`. A saved value must already be of the form its token names, as JSON decodes it,
and is never converted (`constant_values.exact_saved_constant_value`): under the `float`
token a dict is accepted only in exactly that form, and a bare non-finite number (JSON
`1e999` or `NaN`, which `json.loads` reads as a float) is a `ValueError`; an unknown token
is a `ValueError`. A config without a name is refused.

## No cache

A `CachedSource` over a `Constant` is refused at construction (`ValueError`), also
beneath a proxy, another cache or a job slot, and a saved cache config over one is
refused on load, before the inner source is rebuilt (coordinator decision on the Codex
review of 471198b). A proxy or slot can be bound to a `Constant` after the cache was
built, so the check is repeated against the live binding before every read or write of
the cache (sync and async reads, the freshness check, `head()`, `get_all_records()`;
CodeRabbit review of 531b4f3): nothing is read or stored. A cache keeps every row it is given under the source's identity,
which is the name, not the values: two `Constant`s of one name with other values over
one cache database would read as two rows. A `Constant` has nothing to cache.

## Public API and docs

- `orcapod.sources.Constant`, API entry in `docs/api/sources.md`.
- `docs/concepts/sources.md`, "Constant values": the several-value form given to a pod
  over a stream with tags, the mapping form, binding another value.
- `changelog.d/ITL-2213.md` (`### Added`).

## Tests (`tests/test_core/sources/test_constant.py`, public interface)

1. Shape: one row, no tags, columns in name order, Arrow types and non-nullable flags;
   source id `constant_v1:<name>`; record id `arrow_v1:<hex>`, equal to the hash of the
   values table.
2. Several values in more than one keyword and mapping order: one record id, source-info
   tokens, content hash, pipeline hash and table.
3. `True`, `1` and `1.0`: three record ids, one source id.
4. A pod over a stream with two tag and two data columns, in two arrangements; a job on
   the sync and the async orchestrator.
5. Rebinding the slot to another value recomputes; binding back is served from the
   stored results.
6. One instance used twice in a job is fine; two built separately with one name (equal
   values, `0.0` and `-0.0`, two NaN payloads, different values or types) are refused in
   one job (`InconsistentSourceError`).
7. Every refused value (`None`, `Decimal`, `datetime`, `date`, `list`, `dict`, a `str` or
   `int` subclass, `int` out of range); refused names; a missing or non-string source
   name; an empty Constant; a mapping with keywords; every refused saved form.
8. `-0.0` and `0.0`, and two NaNs of other payloads: one record id and one content hash,
   each value's bits stored as given; among several values in more than one order; one
   NaN Constant used twice in a job; `inf` and `-inf` are two values; a pod receives an
   infinite value; save and load of NaN, `inf`, `-inf` and `-0.0`.
9. Save and load round trip (bytes included).
10. The content hash holds the policy marker and not the value.
11. Provisional: listed, marked, warns once; the order-invariance case.

## Out of scope

Richer value types (with an explicit schema), a `Constant` with several rows, and any
change to joins, pods, bind or the job modules.
