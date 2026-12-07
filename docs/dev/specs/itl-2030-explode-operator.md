# ITL-2030 · Provisional list-column expansion

`Explode` expands one layer of parallel list columns. Each input row with lists of length
`N` yields `N` rows. Output row `i` takes element `i` of each selected column and repeats
the input's other user columns. The operation requires at least one expanded tag or a
new index tag. This recovers the members represented in a `Batch` or `GroupBy` result.
Tags dropped by `GroupBy` are unrecoverable.

## Public API

```python
Explode(*columns, index_tag=None, tag_from=None, **kwargs)
stream.explode(*columns, index_tag=None, tag_from=None, label=None)
```

This API is provisional and likely to change. Pass one or more list-valued user column
names positionally, or use `tag_from` alone. The constructor stores unique names in sorted
order. `index_tag` and `tag_from` are mutually exclusive. With neither argument, validation
requires a positional column that is already a list-valued tag. The constructor accepts
the usual `UnaryOperator` options. The stream method binds the operator with the same
`label` convention as `batch` and `tag_by`.

| Call | Resulting tag |
| --- | --- |
| `stream.explode("readings", "weights", index_tag="member")` | A new plain tag named `member`, with positions starting at zero for each input row. It has Arrow type `int64` and is non-nullable. The name must be unused and meet the reserved-name rules used by `AddTags`. |
| `stream.explode("readings", "weights", tag_from="sample")` | Expand `sample` in place, in addition to the value columns. Its existing name becomes or stays a tag. Naming it positionally as well still expands it once. |
| `stream.explode("readings", "weights", "sample")` | If `sample` is already a tag, its elements supply the expanded tag. Binding the previous form against this input normalizes it to the same positional columns and configuration. |

Each value column keeps its role. Expanding a plain tag yields a plain tag, and expanding
a data-tag keeps one field in both roles. The `tag_from` column follows the same rule for
a plain tag or data-tag. If it was data-only, its expanded field becomes a data-tag and
keeps its source-info column. A freshly added tag role follows the existing user tags.
As in `TagBy`, data-tags come first in the data schema, in tag order. Every output data
element comes from the corresponding input data column. Only the index tag and system
provenance are synthesized.

Use the public class name for the identity and error messages and retain the standard
class/module config fields. Declare the provisional name once for registry and golden
classification references.

## Arrow types and schema prediction

- Accept Arrow list, large list and fixed-size list inputs, and the converter's registered
  logical list type. Flatten a single layer of `list<list<T>>` into `list<T>` and keep the
  inner field and nullability. Refuse selected structs, Arrow maps, the converter's
  `dict` encoding, set-valued logical types and unrelated extensions with list-shaped
  storage. A genuine list of structs can carry each struct through as one opaque value.
- For a plain Arrow list, use its declared child type for the output field. Expanded
  fields are non-nullable because expansion rejects null elements. An Arrow null-typed
  element field stays nullable, including in preview and empty expansions. Unchanged
  fields and nested child fields retain their declared nullability. Reuse the normal
  large-type normalization at the stream boundary. In particular, narrow numbers,
  fixed-size binary, and temporal values keep their exact types and bits.
- For a registered logical list, resolve the element annotation through the input data
  context's converter, as `Index` does. Flatten its Arrow storage and restore the resolved
  logical extension around the flattened storage. An unresolvable logical element
  raises `InputValidationError` naming the
  column. Selected values and copied columns stay in Arrow throughout expansion.
- Obtain role and type information from `keys()`, the declared `output_schema()` and
  `typed_zero_row_table(stream)` without reading or computing input rows. Use the declared
  Python schema and input converter when a stream has yet to provide its exact Arrow
  schema. Once an Arrow schema is available, it is authoritative for the child field.
  Share the projection rules between validation, schema prediction and the Arrow expansion.
- Predict `(tag_schema, data_schema)` with the new roles, element types, nullability, and
  suffixed system-tag names when requested. Keep the context and source-info column types
  in the Arrow result, including typed empty results. The public `output_schema()` omits
  source-info, context and content hash as `ArrowTableStream` does. The operator base
  removes input meta columns. Verify prediction independently against
  `unary_static_process(stream).output_schema(...)`.

## Per-row behavior and validation

Input validation checks names, roles and list types from the available schemas. A selected
name must be a user column. Refuse `index_tag` collisions with either user-column group.
The Arrow transform repeats schema checks needed for direct channel execution, where
input validation may have been skipped.

For each input row, inspect the outer list validity and length of every expanded column,
including a distinct `tag_from` column. A null list raises `InputValidationError`, naming
the column and the input row when available. An empty list has length zero. All lists of
a row must have the same length, so a row with an empty list and a nonempty list raises
`InputValidationError` naming the columns, their lengths, and the input row's tags.
A row of empty lists yields
zero rows. This distinguishes absent lists from lists known to have zero members.

A null element in any expanded list raises `InputValidationError` naming the column and
its position. For expanded tags, use the repository's Arrow key equality, including
equal NaNs, signed zeros and exact temporal storage values. A repeat within one parent
row emits `ExplodeRepeatedTagWarning` naming the column and the repeated positions, once
per operator. All elements are emitted. Reusing a tag value in another parent row is
valid. For expanded tags, require an element type with defined Arrow key equality, using
the existing key-type checks with structs excluded and naming the column on refusal.
Expansion of ordinary value columns reads only list shape and validity before taking
elements.

Flatten the selected Arrow arrays once, using a common layout derived from the validated
lengths. The layout supplies one parent row index and one zero-based element position per
output row. Use `take` with the parent row indices for every unselected column, including
the context key. Slices, chunk boundaries and fixed-size lists must produce the same rows
as contiguous input. Preserve input arrival order and element order within a parent on
each path. Cross-run row order follows the upstream's own guarantees.

## Provenance

Mirror the system-tag name extension in `Batch` and `GroupBy`. Each existing system-tag
name gains `::<input pipeline hash hex>` via `append_to_system_tags`. Source-id values
repeat as they arrived. Each record-id value gains `[i]`, where `i` is the zero-based
element position. Both tag modes use this position. The system fields keep their scalar
string type. For example, two parent records `row_0` and `row_1` from source `samples`
with two and three members respectively produce record IDs `row_0[0]`, `row_0[1]`,
`row_1[0]`, `row_1[1]`, and `row_1[2]`. All five rows keep the original source id.

The full system-tag tuple distinguishes sibling rows and preserves distinctions among
parents with unique lineage. Raw streams without system tags keep that absence. Branches
split after expansion can `Rejoin` on one element's provenance per parent and position.
An expanded branch and its unexpanded input have different system-tag names. Two separate
expansions of the same upstream use the same positional lineage, even if their configured
columns or tag mode differ. `Rejoin` still compares any shared user columns. Distinguish
these system tags from the stored record ID in `core/row_ids.py`. The extended columns
already enter `entry_id_preimage`, so the distinct entries flow through instance and
stored record IDs without changing any of those recipes.

An expanded data column's list-valued source-info token contributes token `i` to row `i`,
as with `Index`'s list-token case. Drop exactly one token list layer. Validate token-list
length against its data list and name the owning column if they disagree. Append `[i]` to a
non-empty string token using the same helper as `Index`. An empty or null scalar token
gives each element a null `large_string` token.
Copy source info for unselected data unchanged. A plain tag has no data token. This applies equally to
an expanded column that gains the tag role or already has it. Keep surviving nested token
layers and nullable string leaves under the existing token-shape rules.

## Execution, identity and persistence

Set `ROW_BY_ROW = True`. Each output row uses one parent, and row validation needs only
that parent. The record-batch path uses the existing `async_execute_batches` per-batch
transform and channel lifecycle. The legacy row-channel path applies the same Arrow
transform to a one-row stream with the input pipeline hash and sends its outputs before
reading the next row. This applies to direct async calls and jobs outside batch regions.
Use the inherited typed-empty result from the zero-row transform. Empty inputs or empty
expansions send no packets. Follow the existing operator node failure behavior if a later
input row or batch fails after an earlier one has already been emitted.

Identity is the operator class name, sorted value column names, and the chosen tag
option, when present. For an existing tag named in `tag_from`, binding places the tag in
the positional columns, and the bound operator has the same identity and config as its
positional spelling. The config stores sorted names as a JSON list and the `index_tag`
or `tag_from` key when given. Loading unpacks the stored list into positional arguments.
Permuting names,
tag declarations or the physical table layout changes neither values nor provenance nor
any hash. Upstream column arrangement can change presentation per the existing rule.
List positions are part of the list values. This adds no exception to `ORDER_EXCEPTIONS`.
Public exports, operator config and job save/load cover both modes. Mark `PROVISIONAL =
True` and add the class to `PROVISIONAL_OPERATORS` under ITL-2030. The standard
`ProvisionalHashWarning` and downstream provisional tracking apply.

## Verification and documentation

- Use the arrangements and fingerprints in `tests/test_core/operators/several_items.py`.
  Cover at least two selected columns, multiple tag and data columns, reordered selected
  names, reordered tag declarations and table layouts. Exercise plain tags, data and
  data-tags as expanded values, and each role of `tag_from`. Check in both modes that every
  expanded data-tag has the same value in the tag and data roles.
- Add cases to `test_order_invariance.py` and `test_async_sync_equivalence.py`. Compare
  sync, async row channels and async record batches across different chunk boundaries.
  Check multi-parent provenance and `Rejoin` after a split, typed empty results, list
  nulls, unequal lengths, repeated tag values, one-level nested lists, logical values,
  fixed-size lists, narrow numeric and exact temporal types, element nullability, and
  scalar and list token behavior. Assert config and saved-job identity round trips.
- Add provisional pipeline golden cases for index mode and column mode on a synthetic
  multi-column source, including list tokens, extended system tags, and the data-tag role.
  Pin the content and pipeline hashes and stable row/provenance summaries, including a
  downstream operator to check propagation of provisional status. Add the cases via
  the golden generator. Existing frozen entries keep their current values.
- Add the several-item examples for both tag modes to `docs/concepts/operators.md`, an API
  directive to `docs/api/operators.md`, and the name suffix use to the hash site
  inventory in `docs/reference/hashing.md`. Add `changelog.d/ITL-2030.md`.
