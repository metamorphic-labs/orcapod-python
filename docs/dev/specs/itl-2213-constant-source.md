# ITL-2213: `Constant`, a provisional source of one row

Status: revised for developer decisions CONSTANT-ALWAYS-NAMED and CONSTANT-NEG-ZERO
(December 10, 2026), which replace the earlier default-id design (CONSTANT-DESIGN and
CONSTANT-SHARED are kept where they still apply). A `Constant` is always named.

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
    def __new__(cls, name, mapping=None, /, **values): ...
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
  subclass other than `bool`; `int` in the `int64` range; `float` finite, so NaN and
  infinities are refused. Errors name the column (`Constant: value 'threshold': ...`).
  `None`, `Decimal`, `datetime`, `date`, lists, a `str` subclass and every other type
  are refused.
- **`-0.0` is `0.0`** (CONSTANT-NEG-ZERO). Orcapod matches and hashes `-0.0` as `0.0`
  (the float rule), so `Constant` takes `-0.0` as the value `0.0`: it holds and stores
  `0.0` (positive zero bits), normalized at construction before the sharing key is
  built. `Constant(n, x=-0.0)` is `Constant(n, x=0.0)`: one object, one record id,
  stored bits of `+0.0`, whichever is built first. `AddTags` is unchanged.
- No `label`, `data_context` or `config` arguments: a `Constant` uses the default data
  context. (One shared object cannot carry two labels.)

## Identity

Built through `SourceStreamBuilder` from the one-row values table:

- `SOURCE_KIND = "constant"`, `SOURCE_VERSION = 1`: the id is `constant_v1:<name>`.
- **Record id**: the labelled `arrow_v1` hash of the one-row values table (its names,
  Arrow types and values), in its `to_string()` form, `arrow_v1:<hex>`. Built in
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
  `job.bind({"params": Constant("params", threshold=2.0)})` gives the slot another value
  for a run: every row is computed again; binding back the first value is served from
  the stored results (the same record ids, so the same entries). Bind's existing check
  requires the same column names and types.

## Provisional

Listed in `PROVISIONAL_SOURCES` (`"Constant": "ITL-2213"`), `PROVISIONAL = True`;
building one warns `ProvisionalHashWarning` once per process and identity reads note the
use. Everything downstream of a `Constant` is outside the 0.4.0 freeze. No golden entry
exists or is added.

## Sharing: one object per name and values

- **Key**: `(class, data context key, name, values)`, where `values` is the tuple of
  `(name, type token, value)` in name order. The type token makes `True`, `1` and `1.0`
  three keys (Python's `True == 1 == 1.0` would merge them). `-0.0` is normalized to
  `0.0` first and NaN is refused, so float equality in the key is exact. The given order
  does not enter the key.
- The same name and values built twice is **one object**, so one value written twice in
  a job is one source. The same name with different values is two objects with one
  source id; a job holding both is refused (`InconsistentSourceError`, the
  one-source-object-per-hash rule; with values of another type the two have different
  schemas, refused by the same error).
- **Where**: in `Constant.__new__`; `__init__` does nothing, so an equal construction
  does not rebuild or re-check. Values are checked before the lookup, so a refused
  value is refused on every call. A lock guards the map only: the source is built, and
  the provisional use warned or recorded, outside it (building can run a warning
  handler that builds a `Constant`, on this thread or another thread holding the
  provisional-warning helper's lock). A built source is published under the lock only if
  no equal one was published meanwhile; otherwise the published one is returned. An
  equal construction that returns the shared object records the provisional use.
- **Weak map** (`weakref.WeakValueDictionary`): a `Constant` nothing holds is not kept
  alive; a job holds its sources, so while it lives the next equal `Constant` is the
  same object.
- Nothing on a `Constant` can be changed: setting `label` or `data_context` raises
  `TypeError`; `copy.copy` and `copy.deepcopy` return the object itself.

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
`bytes` value as hex text. `from_config` rebuilds through the constructor,
`Constant(name, values)`, so a loaded job's `Constant` is the live object when one
exists. A saved value must already be of the form its token names, as JSON decodes it,
and is never converted (`constant_values.exact_saved_constant_value`); an unknown token
is a `ValueError`. A config without a name is refused.

## Public API and docs

- `orcapod.sources.Constant`, API entry in `docs/api/sources.md`.
- `docs/concepts/sources.md`, "Constant values": the several-value form given to a pod
  over a stream with tags, the mapping form, binding another value.
- `changelog.d/ITL-2213.md` (`### Added`).

## Tests (`tests/test_core/sources/test_constant.py`, public interface)

1. Shape: one row, no tags, columns in name order, Arrow types and non-nullable flags;
   source id `constant_v1:<name>`; record id `arrow_v1:<hex>`, equal to the hash of the
   values table.
2. Several values in more than one keyword and mapping order: one object, one record id,
   source-info tokens, content hash, pipeline hash and table.
3. `True`, `1` and `1.0`: three objects, three record ids, one source id.
4. A pod over a stream with two tag and two data columns, in two arrangements; a job on
   the sync and the async orchestrator.
5. Rebinding the slot to another value recomputes; binding back is served from the
   stored results.
6. The same name and values twice is one object; the same name with different values in
   one job is refused (`InconsistentSourceError`).
7. Every refused value (`None`, `Decimal`, `datetime`, `date`, `list`, `dict`, a `str` or
   `int` subclass, `int` out of range, NaN, infinities); refused names; a missing or
   non-string source name; an empty Constant; a mapping with keywords.
8. `-0.0`: both build orders give one object, one record id and stored `+0.0` bits;
   `-0.0` among several values in more than one order.
9. Save and load round trip (bytes included), the loaded source the live object.
10. The content hash holds the policy marker and not the value.
11. Provisional: listed, marked, warns once; the order-invariance case.

## Out of scope

Richer value types (with an explicit schema), a `Constant` with several rows, and any
change to joins, pods, bind or the job modules.
