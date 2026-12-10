# ITL-2213: `Constant`, a provisional source of one row

Status: spec for review (phase 1). Decisions CONSTANT-DESIGN and CONSTANT-SHARED
(developer, December 10, 2026) are taken as given; this spec fills in the details the
issue left open and says how each is built.

## Purpose

A function pod sometimes needs a value that is the same for every row: a threshold, a
mode, a scale. `Constant` is a source of exactly one row that holds such values, so the
value enters the pipeline as data, with its own source id, provenance and row hash:

```python
pod(images, Constant(threshold=0.5))
pod(images, Constant(threshold=0.5, mode="fast"))
pod(images, Constant({"threshold": 0.5}, source_id="default_threshold"))
```

The pod's automatic join of `images` (tags `a`, `b`, ...) with a source that has no tag
column is a cross product, so every row of `images` receives the values. This was checked
on `main`: `f.pod(images, one_row_source)` returns one row per image with the value
joined, and the automatic `SelectDataColumns` drops what the function does not take.
Joins and pods need no new code.

## Shape

- One row. No tag column. One data column per value, in **name order** (the order the
  values are given in is not kept, as for `AddTags`, ITL-1269), so the table, its hash,
  the default source id and every downstream hash are the same for any keyword order.
- Each column's type is the value's exact Python type mapped by the data context's type
  converter: `bool` to `bool`, `int` to `int64`, `float` to `double`, `str` to
  `large_string`, `bytes` to `large_binary`. Every column is **non-nullable** (so a
  function parameter typed `float` accepts it).
- Record id: the position, `row_0` (`record_id_columns=()`; key columns `()` in the
  identity). There is no other row, and there are no tag columns to key on.
- No data-tags (there are no tags), so `tag_only_columns` does not apply and is not taken.

## Construction

```python
class Constant(RootSource):
    def __new__(cls, mapping=None, /, *, source_id=None, **values): ...
    def __init__(self, mapping=None, /, *, source_id=None, **values): ...
```

- Values are given either as keywords or as one positional mapping (`Mapping[str, value]`).
- **Both a mapping and keywords: refused** (`TypeError`). `Condition.of` merges the two
  and refuses only a name given twice with different values; `Constant` is stricter
  because the mapping form exists only for names a keyword cannot spell, and there is
  no use in mixing the two. One rule, no merge.
- **A column named `source_id`** (or any name that is not a Python identifier) is given
  in the mapping form: `Constant({"source_id": "abc"})`. The keyword `source_id` is
  always the source's name.
- **No value: refused** (`ValueError("Constant: no value given")`), also for an empty
  mapping.
- **Names**: a name must be a non-empty `str` (`TypeError` / `ValueError`), and is
  checked by the source rules every source uses: `require_source_column_names` (the
  reserved `_` prefix, `ReservedColumnNameError`) and
  `schema_utils.require_names_without_separator` (`::`).
- **Values**: exactly `bool`, `int`, `float`, `str` or `bytes`, checked by `AddTags`'s
  `_checked_value` (exact type, no subclass other than `bool`; `int` in the `int64` range;
  `float` finite, so NaN and infinities are refused). The check is moved, unchanged, to a
  shared place both use (`core/constant_values.py`: `checked_constant_value`,
  `ConstantValue`, the type tokens), so there is one rule. Errors name the column:
  `Constant: value 'threshold': ...`. `None`, `Decimal`, `datetime`, `date`, lists,
  arrays, a `str` subclass and every other type are refused at construction. Richer
  types come later with an explicit schema (not in this issue).
- **`-0.0` is refused** (`ValueError`, "write 0.0"). Reason: Orcapod's table hash
  (`arrow_v1`) normalizes `-0.0` to `0.0` (the float rule, ITL-1179), so
  `Constant(x=-0.0)` and `Constant(x=0.0)` would have one default source id and one
  content hash while storing different bits: two objects with one hash, which the
  one-source-object-per-hash rule refuses in a job, and a cache keyed by the hash would
  serve one for the other. Stored values are never rewritten, so the value is refused,
  not changed to `0.0`. `AddTags` keeps accepting `-0.0` (a tag is not hashed into a
  source id); the extra check is `Constant`'s own, applied after the shared one.
- No `label`, `data_context` or `config` arguments: a `Constant` uses the default data
  context. Every keyword other than `source_id` is a value. (These would also break the
  sharing below: one object cannot carry two labels.)
- `source_id`: the source's name, as for every source (`constant_v1:<name>`); checked by
  `RootSource` (`require_source_name`, `SourceNameWarning` for a name shaped like an id).

## Identity

An ordinary root source, built through `SourceStreamBuilder` from the one-row table:

- `SOURCE_KIND = "constant"`, `SOURCE_VERSION = 1`, so the id is `constant_v1:<name>`.
- Default name: the builder's hash default, `<algorithm label>:<hex>` of the table
  (`hash_source_name`), so the values (names, types, values) enter the source id.
  The default source id is `constant_v1:arrow_v1:<hex>`.
- Content hash: the root source recipe `(source_id, Arrow schema identity, ())`.
  With a given `source_id` the value does not enter the content hash (a source's content
  hash is an address), but it enters every row's data hash, so a function's memoized
  results stay correct when the value changes under one name.
- Pipeline hash: the Arrow schema identity (names and types), as for every source.
- `TABLE_IS_ROWS = True`: `as_table()` and `iter_data()` read the one stream, as for
  `ArrowTableSource`, so the sync and async orchestrators take the table route.
- It is a job slot like any source (named by its source name), so
  `job.bind({"<name>": Constant({...}, source_id="<name>")})` changes the value for a
  run; bind's existing check requires the same column names and types.

## Provisional

Listed in `PROVISIONAL_SOURCES` (`"Constant": "ITL-2213"`), `PROVISIONAL = True`; the
`RootSource` constructor warns `ProvisionalHashWarning` once per process
(`warn_provisional_source`) and identity reads note the use. Everything downstream of a
`Constant` is outside the 0.4.0 freeze. No golden value moves; no golden entry is
added (if one is added later it goes into the provisional files, declared
`provisional=("Constant",)` like `DerivedSource`, which would need
`DECLARABLE_PROVISIONAL_SOURCES`; not in this issue).

## Sharing: one object per equal `Constant`

Equal `Constant`s are one object in a process, so `Constant(threshold=0.5)` written
twice in one job satisfies the one-source-object-per-hash rule (ITL-1469), while
Constants with different values are different objects.

- **Key**: `(data context key, given name or None, values)`, where `values` is the tuple
  of `(name, type token, value)` in name order. The type token (`"bool"`, `"int"`,
  `"float"`, `"str"`, `"bytes"`) is part of the key, so `True`, `1` and `1.0` are three
  values (Python's `True == 1 == 1.0` would merge them; their Arrow types differ, so they
  are three sources). `-0.0` is refused and NaN is refused, so float equality in the key
  is exact. The keyword order does not enter the key (name order).
- **Given name or `None`**, not the resolved name: a default-named `Constant` and one
  given the same values with a name are two sources (two ids). Corner case, documented
  and not refused: a name given equal to the default's text (`source_id="arrow_v1:<hex>"`)
  gives a second object with the same id; a job holding both refuses them as one hash
  with two objects, as for any source.
- **Where**: in `Constant.__new__`; `__init__` does nothing, so the second call does
  not rebuild or re-check anything. Validation happens before the lookup (the key needs
  checked values), so a refused value is refused on every call. A lock guards the map
  only: the source is built, and the provisional use warned or recorded, outside it,
  because building can run user code (a warning handler) that may build a `Constant`,
  on this thread or on another thread that holds the provisional-warning helper's lock
  (calling that helper under the map's lock deadlocked, the opposite lock order). The
  built source is published under the lock only if no equal one was published
  meanwhile; otherwise the published one is returned, so there is still one object. An equal
  construction that returns the shared object records the provisional use, as a new one
  does (the warning stays once per process). `copy.copy` and `copy.deepcopy` return the
  object itself.
- **Weak map** (`weakref.WeakValueDictionary`), not a strong one. The rule needs one
  object per hash among the objects a pipeline or job can hold; a job holds its
  sources, so while any job (or variable) holds a `Constant` it stays in the map and the
  next equal `Constant` returns it. When nothing holds it, no job can meet it again, and
  a new object for the same values is harmless. A strong map would keep every value ever
  built alive for the whole process (a sweep over thresholds grows without bound).
- **Loading**: `from_config` builds through the same constructor, so a loaded job's
  `Constant` is the live object when one exists. A saved default name is not passed
  back as `source_id` (that would key the object as named and give a second object
  for the live default one): the default is recomputed from the values and must equal
  the saved name (otherwise `ValueError`: the saved job was made by another
  implementation; this cannot happen within `constant_v1`). A given name is passed as
  `source_id`.
- Sharing has no other effect: nothing on a `Constant` can be changed after it is built
  (no restriction, no `where()`); setting `label` or `data_context` raises `TypeError`
  (a Constant is shared by every equal construction; build another one instead).

## Saved config

```python
{
    "source_type": "constant",
    "values": [{"name": "mode", "type": "str", "value": "fast"},
               {"name": "threshold", "type": "float", "value": 0.5}],
    "source_name": ..., "source_name_given": ..., "source_version": 1,
    ...identity fields (`_identity_config`)...
}
```

Values in name order, each with its type token; a `bytes` value as hex text, as
`AddTags` saves it. `from_config` rebuilds each value from its token (an unknown token
is a `ValueError`) and checks it like a new value. A saved value must already be of the
form its token names, as JSON decodes it, and is never converted: a `bool` a JSON
boolean, an `int` a JSON integer (not a boolean), a `float` a JSON number with a fraction
or exponent, a `str` a string, a `bytes` value hex text; anything else is a `TypeError`
naming the column (`constant_values.exact_saved_constant_value`). `Constant` is added to the source
registry of `pipeline/serialization.py` (and its saved display name). Neither
`pipeline/job.py` nor `pipeline/base.py` is touched.

## Public API and docs

- `orcapod.sources.Constant` (exported from `core/sources/__init__.py`), API page entry
  in `docs/api/sources.md`.
- `docs/concepts/sources.md`: a short section "Constant values" with the several-value
  form (`Constant(threshold=0.5, mode="fast")` given to a pod over a stream with tags),
  the mapping form for a `source_id` column and a given name, and the provisional
  listing updated (`['Constant', 'DerivedSource', 'PollingSource']`). Samples follow the
  docs-sample rules (every printed line shown).
- `changelog.d/ITL-2213.md` (`### Added`).

## Tests (`tests/test_core/sources/test_constant.py`, public interface only)

1. Shape: one row, no tags, columns in name order, Arrow types and non-nullable flags;
   record id `row_0`; default source id `constant_v1:arrow_v1:<hex>`.
2. Several values in more than one keyword order (and the mapping form in another
   order): one object, the same source id, content hash, pipeline hash and table.
3. A pod over a stream with two tag columns and two data columns (and a second
   arrangement: tag order reversed, table layout changed): every row gets the values,
   results equal across arrangements; run in a job on the sync and the async
   orchestrator, results equal.
4. Rebinding the slot to another value (same given name) recomputes every row; binding
   back to the first value serves the stored results (no function call, counted).
5. Two equal Constants in one job: one object, the job runs. Two with different
   values under one given name in one job: one source id, so one slot, held by two
   objects: refused by the one-source-object rule (`InconsistentSourceError`; with
   values of one type the two have one content hash, with another type two schemas).
   `SourceSlotNameCollisionError` is what two kinds under one name give (a `Constant`
   and a `DictSource` named `params`), since their source ids differ.
6. Every refused value type (`None`, `Decimal`, `datetime`, `date`, `list`, a `str`
   subclass, an `int` subclass, `int` out of range, NaN, infinities, `-0.0`); refused
   names (`_x`, `a::b`, `""`, non-`str`); an empty Constant; a mapping with keywords.
7. `True`, `1` and `1.0` are three objects with three source ids.
8. Save and load: a job over a default-named and a given-named Constant reloads with the
   same values and source ids (bytes included), and the loaded source is the live object.
9. Provisional: listed, marked, warns once; `test_order_invariance` gets a case for the
   new source kind if it enumerates exported sources.

## Out of scope

Richer value types (with an explicit schema), a `Constant` with several rows, and any
change to joins, pods, bind or the job modules.
