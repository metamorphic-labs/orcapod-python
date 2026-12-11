# ITL-2235: merge several streams into one, tagging each row with its input

Status: draft for developer review (2026-12-10). Spec only: nothing here is implemented.
The implementation follows the approved spec in its own issue.

Related: ITL-2234 (tag routing, `docs/dev/specs/itl-2234-tag-routing.md`, PR #759), whose
open question Q5 asks for this operator; ITL-2233 (pipeline pod,
`docs/dev/specs/itl-2233-pipeline-pod.md`, PR #758); ITL-1196 and ITL-1269 (`AddTags`);
ITL-1336 (`Rejoin`); ITL-1154 (record ids and folds); ITL-1564 (the derived-source lineage
fold).

## In one paragraph

`Union(tag="modality")({"rgb": a, "depth": b})` puts every row of every input into one
output stream, without joining anything. The inputs are given as one mapping, keyed by the
value each input's rows receive in a new tag column (`modality` holds `"rgb"` on every row
of `a` and `"depth"` on every row of `b`). Every input has the same user tags and the same
data columns, with identical Arrow types. A row's data values, data types and source info
tokens pass through unchanged; the operator adds one tag (allowed: it synthesizes a tag,
never data, as `AddTags` does) and replaces each input's system tags with one canonical
source-id and record-id pair, whose record id is readable text naming the input and the
row's original system-tag pairs. The mapping is a set: the order of its entries never
changes a row, a hash, a stored path or a column. This is the answer to ITL-2234's finding
that disjoint branches cannot be rejoined: route, process each branch, then union the
branches back into one stream.

## 1. The user's view, by example

Two synthetic sources, each with two tag columns and two data columns:

```python
import pyarrow as pa
import orcapod as op
from orcapod.operators import Union

def frames(source_id, values):
    table = pa.table({
        "session": ["s1", "s1", "s2"],                # tag
        "camera":  ["left", "right", "left"],         # tag
        "frame":   values,                            # data (large_binary)
        "exposure": [1.0, 2.0, 1.5],                  # data (double)
    })
    return op.sources.ArrowTableSource(
        table, tag_columns=["session", "camera"], tag_only_columns=True,
        source_id=source_id,
    )

rgb = frames("rgb_frames", [b"\x01", b"\x02", b"\x03"])
depth = frames("depth_frames", [b"\x11", b"\x12", b"\x13"])

merged = Union(tag="modality")({"rgb": rgb, "depth": depth})
```

`merged` has six rows:

| session | camera | modality | frame | exposure | from |
|---|---|---|---|---|---|
| s1 | left | depth | `\x11` | 1.0 | `depth`, row 0 |
| s1 | right | depth | `\x12` | 2.0 | `depth`, row 1 |
| s2 | left | depth | `\x13` | 1.5 | `depth`, row 2 |
| s1 | left | rgb | `\x01` | 1.0 | `rgb`, row 0 |
| s1 | right | rgb | `\x02` | 2.0 | `rgb`, row 1 |
| s2 | left | rgb | `\x03` | 1.5 | `rgb`, row 2 |

Its system tags (with `columns={"system_tags": True}`) are one pair, named after the union's
pipeline hash `<P>` (section 4.1). For the first row:

```text
_tag_source_id::<P>  = "arrow_table_v1:depth_frames"
_tag_record_id::<P>  = {"input":"depth","pairs":[["_tag_record_id::<S>","arrow_table_v1:depth_frames","row_0"]]}
```

where `<S>` is the sources' schema hash (both sources have one schema, so one `<S>`).

| What | Spelling | Result |
|---|---|---|
| two inputs | `Union(tag="modality")({"rgb": rgb, "depth": depth})` | the six rows above |
| entries in another order | `Union(tag="modality")({"depth": depth, "rgb": rgb})` | the same stream: same rows, row order, hashes, columns |
| three inputs | `Union(tag="modality")({"rgb": rgb, "depth": depth, "ir": ir})` | nine rows, `modality` in `depth`, `ir`, `rgb` |
| one input | `Union(tag="modality")({"rgb": rgb})` | three rows; the new tag and the canonical pair (open question Q6) |
| the same stream twice | `Union(tag="pass")({"first": rgb, "second": rgb})` | six rows, each `rgb` row twice, told apart by `pass` and by record id |
| a step label | `Union(tag="modality")({...}, label="all_frames")` | job node `all_frames` |

### 1.1 Route, process each branch, union back (with ITL-2234)

```python
r = frames_all.route({"rgb": {"modality": "rgb"}, "depth": {"modality": "depth"}})

# Each branch holds one modality, so its modality tag is constant; drop it, process
# the branch, and let the union restore it.
rgb_done = enhance_color(r.rgb.drop_tag_columns("modality"))      # function pod
depth_done = fill_holes(r.depth.drop_tag_columns("modality"))     # function pod

back = Union(tag="modality")({"rgb": rgb_done, "depth": depth_done})
```

`back` has every routed row once (the routes are disjoint), under the user tags of the
input, with each branch's own processing. Two points:

- Dropping the constant tag inside a branch keeps each branch's tag tuples unique (within
  the branch the tag has one value), and the union restores it. Without the drop the union
  needs another tag name: the new tag may not be named like an existing column (2.2).
- `back`'s system tags are the union's canonical pair, not the input's. So `back` cannot be
  rejoined with `frames_all` or with a branch: their system-tag columns differ, and
  `Rejoin` refuses inputs whose system-tag columns differ. This is expected (developer,
  2026-12-11). The original rows are still reachable: every record id names its input and
  the row's original system-tag pairs (4.2).

ITL-2234 section 6 found that disjoint branches cannot be put back together with `Rejoin`
(an inner join on system tags, empty for disjoint branches) nor with `Join` (which doubles
the system tags), and that a union operator is needed. This operator is that answer.

## 2. Interface

### 2.1 The operator

```python
Union(tag: str)                              # the operator, holding the new tag's name
Union(tag)(inputs: Mapping[str, Stream], *, label: str | None = None) -> Stream
```

- `Union(tag="modality")` builds the operator. Its only argument is the new tag's name.
- Calling it takes **one mapping** from tag value to stream. There is no positional form
  (`Union(tag)(a, b)`) and no keyword form (`Union(tag)(rgb=a, depth=b)`): positions would
  let argument order decide which value a stream gets, and keywords would collide with
  `label` and restrict values to identifiers. A mapping states that the inputs are a set
  keyed by value.
- `process` takes the same mapping. `__call__` stays an alias of `process` (every operator's
  rule), with `label` as for any operator.
- No stream method: a union has no distinguished first input. Whether to offer a module
  function `op.union({...}, tag=...)` is open question Q7.

Name: `Union` (ITL-2234's Q5 used it). `Merge` would be confused with `MergeJoin`, which
joins. Unlike SQL `UNION`, nothing is deduplicated: no two output rows are equal anyway,
since each carries its input's value (section 3). Alternatives are open question Q1.

### 2.2 The new tag

- **Name**: a non-empty `str`; refused when building the operator if reserved
  (`schema_utils.require_names_not_system`, which covers the `_` prefix, meta, system-tag
  and source-info names) or holding `::` (`require_names_without_separator`), as `AddTags`
  refuses its names. A name equal to any column of any input (a user tag, a data-tag, a data
  column) is refused at validation (`InputValidationError` naming the column and the
  inputs that hold it).
- **Values**: the mapping's keys. Recommended for version 1: `str` only, non-empty,
  exactly `str` (no subclass). The tag is `large_string`, non-nullable.
  - `AddTags` accepts `bool`, `int`, `float`, `str` and `bytes` (`TagConstant`,
    `_checked_value` in `core/operators/add_tags.py`; the brief's `core/constant_values.py`
    does not exist). Here the values are dictionary keys, and Python merges equal keys
    before the operator sees them: `{1: a, True: b}` is one entry, as are `{0.0: a, -0.0: b}`
    and `{1: a, 1.0: b}`. A silently lost input is a wrong result that no check can see.
    So `bool` and `float` are refused; `int` (exactly `int`, in the `int64` range) is open
    question Q2; `bytes` cannot be written in the JSON record id without an encoding and is
    refused.
  - All values must have one type (one Arrow type for the column); with `str` only, this
    holds by construction.
- **Placement**: after the inputs' user tags (as `AddTags` places its tags), before the data
  columns. A plain tag, never a data-tag.

### 2.3 What the inputs must agree on

Checked at validation (graph build) from the inputs' schemas, and again on the async path
from each input's first row; nothing is computed to check it. Each refusal is an
`InputValidationError` naming the column, the inputs (by their values) and both sides.

| Item | Rule |
|---|---|
| User tag columns | The same names in every input. |
| Data-tags | The same data-tag names in every input (a column is a data-tag in all inputs or in none). |
| Data columns | The same names in every input. |
| Arrow types | Identical for each tag and data column after large normalization (`arrow_utils.shared_arrow_type`, error by `require_shared_arrow_type`), nullability included at every depth (open question Q3: allow `T` beside `T \| None`?). |
| Source info token columns | Identical Arrow type per column across inputs (`require_shared_arrow_type`), as `Join` requires for a shared data-tag's token column. An input from `Batch(1)` (list tokens) and an input with string tokens holding the same list data are refused; the remedy is to bring both to one form first (the limitation `Join` already documents, ITL-1522). |
| System-tag pairs | Each input has at least one complete pair (as many source-id as record-id columns, matched by name). A raw `ArrowTableStream` with no system tags is refused: its rows would have no lineage to record. The inputs need not have the same system-tag columns or the same number of pairs. |
| Data context | One data context for every input (section 7). |
| Meta (`__`) columns | Not carried, as by every operator (`meta_columns.py`). |

Why identical columns (developer, 2026-12-11): a union of inputs with different columns
would fill the missing cells with nulls that came from no input, which is data no input
holds. A user aligns the inputs first (select, drop, map) and the union never invents a
value.

## 3. Semantics

### 3.1 Rows

- The output holds every row of every input, once per input it belongs to (the same stream
  under two values gives each row twice, section 1).
- Each output row is its input row with the new tag set to the input's value and its system
  tags replaced by the canonical pair (section 4). Data values, data-tags, data types,
  nullability and source info tokens with their types are the input's, bit for bit: rows
  are taken from the input's Arrow tables (`concat_tables` after the columns are set), never
  through Polars and never from Python values.
- **Row order** (sync): the inputs in value order (Python `str` order, code point by code
  point), each input's rows in their own order. It is a stable convenience; the order of
  the mapping's entries never changes it. The async path yields rows as they arrive
  (section 9); a stored table is a set of rows.
- **Column order**: the new tag after the user tags, every other column in the layout of the
  input whose value sorts first. Presentation only: no hash or stored path follows column
  order.

### 3.2 Uniqueness

- **System tags**: if each input's rows have distinct system-tag values (the rule every
  stream already holds), the output's record ids are distinct: two rows of one input differ
  in their pairs, and two rows of different inputs differ in `"input"`. The `"input"`
  member is what keeps apart two inputs that went through identical steps from one source
  and so carry identical system-tag column names and values (the same stream twice is the
  extreme case).
- **User tags**: if each input's user-tag tuples are distinct, the output's tuples are
  distinct, since the new tag tells inputs apart. The union adds no requirement of its own
  here.

## 4. System tags, record id and source id

### 4.1 Column names

The output carries exactly one pair:

```text
_tag_source_id::<P>
_tag_record_id::<P>
```

`<P>` is the bare hex of the union's own output pipeline hash: the value
`merged.pipeline_hash().to_hex()` returns, which is also the hash in the operator cache's
path. It is a hash written into a name, so it carries no label (hash label rule).

- Why not extend an input's name (as `Batch` appends its input's pipeline hash): the inputs'
  system-tag names differ in general (different sources, or one input through a `Join` with
  two pairs), so there is no single name to extend. The union's own pipeline hash commits to
  every input's pipeline hash, to the tag name and to the values, so two unions differ in
  names exactly when they differ in pipeline identity.
- `output_schema()` predicts the names without computing: the pipeline hash is computed from
  the operator's pipeline identity and the inputs' pipeline hashes. One helper computes it
  for both the operator's prediction and the output stream (`identity_chains`), so the two
  can never differ; a test compares the prediction with `static_process(...).output_schema`.
- Open question Q4: two blocks, `_tag_source_id::<output schema hash>::<P>`, mirroring a
  source's schema block. Recommendation: one block, since `<P>` already commits to the
  schemas.

### 4.2 Record id

The record id is readable text, not a hash (decision RECORD-ID-OPAQUE: a record id is an
opaque string that may carry extractable information). Its form is the canonical JSON of:

```json
{"input":"<the input's value>","pairs":[["<record-id column>","<source id>","<record id>"], ...]}
```

- `"input"` first, then `"pairs"`; compact separators (`","` and `":"`), no spaces,
  `ensure_ascii=False`: the same canonical JSON as `key_row_identifier` writes
  (`json.dumps(..., separators=(",", ":"), ensure_ascii=False)`).
- `pairs` holds one triple per system-tag pair of the input row: the **record-id column
  name** (`_tag_record_id::...`), that row's source-id value and record-id value. Triples are
  in the order of the record-id column names (sorted as `str`), the order
  `derived_source.read_stored_lineage` already uses; never in table layout order.
- Every system-tag value is a non-null string (the private stream factory requires it), so
  every triple is three strings.
- Built only in `core/sources/stream_builder.py`: a row function
  `union_row_identifier(input_value, pairs)` beside `key_row_identifier`, and a column
  function beside `row_identifiers` that writes the same text for a whole table. A property
  test checks the two agree byte for byte over generated pairs, as `TestByteIdentity` does
  for key ids. The type is `large_string`, like every record id.
- A union over a union embeds the inner record id as a string, so its text is escaped once
  more. Ids grow with nesting (each level adds the input value, the column names and one
  layer of escaping); this is the price of a readable id and is acceptable for the nesting
  depths pipelines use. Open question Q5 asks whether to flatten instead.

Example, an input that went through `Join` (two pairs):

```json
{"input":"rgb","pairs":[["_tag_record_id::<S1>::<J>:0","arrow_table_v1:rgb_frames","row_0"],["_tag_record_id::<S2>::<J>:1","arrow_table_v1:calibration","{\"session\":\"s1\"}"]]}
```

A provenance trace reads the id back: the input's value names the upstream branch, and each
triple names a system-tag column of that input and the values that select the original row
there. No lookup table is needed.

### 4.3 Source id value

- An input row with **one** pair: the source id is that pair's source-id value, unchanged
  (`arrow_table_v1:depth_frames` above).
- An input row with **several** pairs: the fold of its source-id values in the order of
  their record-id column names (the order of `pairs`), by
  `arrow_utils.fold_system_tag_values(values, label=UNION_FOLD_LABEL)`, giving
  `"union_v1:<64 hex>"`. `UNION_FOLD_LABEL = "union_v1"` is a new label constant defined
  beside the operator (in `core/operators/union.py`), as `BATCH_FOLD_LABEL` and
  `GROUP_BY_FOLD_LABEL` are beside theirs; it is added to the label list in
  `docs/reference/hashing.md` and to the hash site inventory (a stored value, a hash
  carrying its label).
- The fold reuses the one fold helper rather than a new procedure: the members are text,
  their order is fixed by the column names, and the helper's preimage decodes back to the
  ordered list. The column names do not enter the source-id fold: they are in the record
  id, and the source id names where the data came from, not how it was joined.
- The source id is built from the row's values only; the input's value does not enter it
  (two inputs reading one source show one source id, which is true).

## 5. Identity

- **Operator identity**: `("Union", tag, values)` where `values` is the tuple of the
  mapping's keys sorted. `pipeline_identity_structure` is the same (it holds no data).
- **Argument symmetry**: a tuple, positions in value order. The call sorts the mapping by
  value and hands the streams to the operator machinery positionally in that order, so
  position *i* is always the stream of the *i*-th value. Entry order is gone before
  anything is hashed; swapping which stream gets which value is a different operation and
  changes every hash (correct: different rows get different tags). This is neither
  `MergeJoin`'s tuple (argument order) nor `Join`'s `SymmetricGroup` (indistinguishable
  inputs): the inputs are distinguishable, and the operator names them by value.
- **Pipeline hash**: the operator's identity and the inputs' pipeline hashes in value order
  (`pipeline_argument_group`), as for every operator. Order-free over the mapping.
- **Content hash**: the pair of the pipeline hash and the source chain
  (`core/identity_chains.py`), as for every downstream stream.
- **Node hash**: the pipeline hash with its name chain; the node label defaults to
  `Union` (with the usual collision suffix) or `label=`.
- A repeated input (one stream under two values) is two positions in the tuple; nothing is
  folded or deduplicated.
- **Stored-table scope**: an operator job node with `LOG` or `REPLAY` keeps its cache in
  `odb_v3` under the union's pipeline hash, like every operator node; the cache's whole-row
  key (`_record_hash`) covers the new tag and the canonical system tags. `CacheMode.OFF`
  (the default) stores nothing. A function pod after a union keeps its pipeline table under
  its own path; its results are found by input data hash, so a row that was computed before
  the union is not computed again after it.

## 6. Source info tokens and data-tags

- Every source info token passes through unchanged, with its type: a union neither merges,
  folds nor creates a token. The new tag has no source info (no tag has).
- A data-tag of the inputs stays a data-tag, with its token; the new tag is plain
  (`DATA_TAGS_ISSUE = None`).
- Token column types must agree across inputs (2.3). The output's token column type is the
  shared type; never one input's chosen over another's.
- The token-shape rule (ITL-1491) holds: each output column is a concatenation of columns
  that already satisfy it under one type.

## 7. Data context

One data context per datagram (ITL-1359). Recommendation: refuse inputs of different data
contexts (`InputValidationError` naming both keys and the inputs), checked from the inputs'
data context keys when the rows are read (sync) and from each input's rows (async). A
union does not gather rows into one, so it could keep each row's own context; but an
`ArrowTableStream` reports one context for its rows (`iter_data`, ITL-1359), and today only
`std:v1:default` exists. Refusing is the simple rule; it can be relaxed when a second data
context exists.

## 8. Restrictions

- A union over restricted sources is allowed; each restriction applies before the union,
  and `RunSummary` records each restricted slot as usual.
- A caching union node (`LOG`, `REPLAY`) over a restricted source is refused like every
  caching operator node (`restrictions.refuse_restricted_operator_cache`, at the same
  points).
- A pipeline keeps one restriction per source identity (`require_one_restriction`): two
  inputs over one table restricted two ways are refused, as for any pipeline.

## 9. Sync, async and head

- **Sync** (`static_process`): validate (2.3); for each input in value order, read its table
  with system tags and source info, build the canonical pair columns with the two
  `stream_builder` column functions, drop the input's own system-tag columns, add the new
  tag column (a constant `large_string` column, as `AddTags._constants` builds), and
  concatenate. Zero-row inputs contribute nothing; the zero-row output table
  (`typed_zero_row_table`) is the operator applied to the inputs' zero-row tables, as for
  every operator.
- **Async, rows** (`async_execute`): no barrier. Each input channel is read concurrently;
  each row is rewritten with the same rule (built from the row's Arrow tables, never from
  `as_dict()`) and sent on as it arrives. The rows equal the sync path's as a set (types,
  nullability, column order, system tags, content hashes); the arrival order is not the
  sync order, as for `Join`. Added to `test_async_sync_equivalence.py`, compared as sets.
- **Async, record batches**: version 1 keeps the union on the row form. The record-batch
  region (ITL-1845) takes unary library operators only; `ROW_BY_ROW` is declared for
  operators whose one input's batches are each processed alone. Each union output row does
  come from one input row, so a union could forward each input's batches with the rewrite
  applied; opening the region to N-ary row-by-row operators is a separate change (open
  question Q8).
- **head() and preview**: compute nothing. The head is built from each input's head in value
  order (no function, no poll), rewritten as above.
- Large-type normalization, the dictionary refusal and the token-shape rule apply at
  `ArrowTableStream.__init__`, as for every operator result.

## 10. Save and load

- Saved as an operator node of class `Union` with config `{"tag": "<name>", "values":
  ["depth", "rgb"]}`; `values` sorted, aligned with the node's saved upstreams, which are
  saved in value order.
- A load rebuilds the operator and binds its upstreams by position in value order. A saved
  config whose `values` are not sorted, hold a repeat, or do not match the number of
  upstreams is refused naming the node.
- A read-only load (`PipelineJob.load(read_only=True)`) reads a stored union's results like
  any operator node's.

## 11. Provisional status

`Union` is added to `PROVISIONAL_OPERATORS` with `"ITL-2235"` and sets `PROVISIONAL =
True`: its record-id form, system-tag names and fold label are new and not yet proven.
Building or loading one issues `ProvisionalHashWarning` once per process. Golden cases
declare it (`provisional=("Union",)`) and live in the provisional golden files. It is added
to `tests/test_core/test_order_invariance.py` (a new operator fails there until it has a
case) and to the exported-operator lists.

## 12. Open questions, with recommendations

- **Q1. Name.** `Union` (recommended; ITL-2234 Q5's name, no confusion with `MergeJoin`),
  `Stack`, or `MergeStreams`.
- **Q2. Integer values.** Recommendation: `str` only in version 1. `int` would be safe if
  exactly `int` (not `bool`, which equals `1` as a key) in the `int64` range, giving an
  `int64` tag and a JSON number in the record id; add it when a use appears.
- **Q3. Nullability differing between inputs.** Recommendation: refuse (`T` against
  `T | None` is a type difference; the governing rule is no implicit widening). The
  alternative, the output nullable when any input is, changes no value but gives the
  non-nullable input's rows a field flag they did not declare.
- **Q4. System-tag column names.** One block, `::<P>` (recommended), or two blocks,
  `::<output schema hash>::<P>`.
- **Q5. Nested unions.** Embed the inner record id as a string (recommended: one rule,
  readable, reversible one level at a time), or flatten nested union ids into one `pairs`
  list (shorter, but a second form of the id and a special case for one operator).
- **Q6. One input.** Allow (recommended): the result is the input with the tag and the
  canonical pair, a uniform rule that keeps a pipeline building a mapping of variable size
  working at size one. Refusing would make the one-entry case a special error.
- **Q7. A module function.** `op.union({...}, tag=...)` beside the operator form. Not
  recommended for version 1 (no other operator has one; `Union(tag=...)(...)` reads well).
- **Q8. Record-batch region.** Recommendation: row form in version 1; a separate issue for
  letting N-ary operators whose rows each come from one input row forward record batches.
- **Q9. Restoring an existing tag.** In section 1.1 the user drops the constant tag before
  the union. A mode where the new tag may equal an existing tag whose value in each input
  is the input's key would need the operator to read and check tag values at run time.
  Recommendation: no; the drop is explicit and cheap.

## 13. Test plan

Inputs from the several-items family (`tests/test_core/operators/several_items.py`): two or
more tag columns and two or more data columns, a data-tag, a nullable column, in more than
one arrangement (tag order, table layout), on the sync and the async path.

- **Several inputs, several orders**: two, three and four inputs; the mapping in at least
  two entry orders; inputs whose tag columns are declared in two orders and whose tables
  have two layouts. Equal rows, row order (sync), column types, system-tag names and
  values, content, pipeline and node hashes, stored paths. A case in
  `tests/test_core/test_order_invariance.py`.
- **Swapped values**: the same two streams under swapped values give different rows (the
  tag) and different hashes.
- **Rows unchanged**: every data value, data-tag, type, nullability, source info token and
  its type equal the input row's (compared with the input table taken by index), including
  a `date64` off midnight, a `decimal256`, a logical type (`Path`) and a list column.
- **System tags**: inputs with one pair; inputs through a `Join` (two pairs) and through two
  joins (three pairs); an input from `Batch` and from `GroupBy` (folded pair); inputs with
  different numbers of pairs in one union. The output has exactly one pair, named
  `::<P>` with `<P>` equal to `merged.pipeline_hash().to_hex()`; the prediction equals
  `static_process(...).output_schema(...)`.
- **Record id**: the exact text for each case above (pinned strings); pairs in record-id
  column name order whatever the table layout; the row and column builders agree byte for
  byte (property test); a union over a union; reading the original rows back from the id.
- **Source id**: one pair keeps the value; several pairs give `union_v1:<hex>` equal to
  `fold_system_tag_values` over the values in column-name order.
- **Uniqueness**: the same stream twice; two inputs that went through identical steps from
  one source (identical system-tag names and values) give distinct record ids.
- **Refusals**: an empty mapping; a non-`str`, empty or subclassed value; a `bool`, `float`
  or `bytes` value; a reserved or `::` tag name; a tag name equal to a column of one input;
  differing user tags, data-tags or data columns; differing Arrow types (width, nullability
  at the top level and nested); differing token column types (`Batch(1)` beside a source
  of lists); an input with no system tags; inputs of two data contexts. Each names the
  column and the inputs, on both paths.
- **Route and union round trip**: route by a tag into disjoint branches, drop the tag,
  process each branch with a function pod, union back under the same tag name: every row
  once, the original user-tag tuples, the processed data. `Rejoin` of the result with a
  branch is refused (system-tag columns differ).
- **Identity and storage**: equal declarations in two pipelines give equal hashes; a `LOG`
  union stores in `odb_v3` under `<P>` and `REPLAY` reads it back; a function pod
  downstream finds earlier results by input hash.
- **Restrictions**: a union over a restricted source; a caching union over one is refused.
- **Save and load**: a job with a union saves, loads and runs with equal hashes and rows; a
  read-only load reads stored results; a saved config with unsorted, repeated or
  mismatched values is refused.
- **Async**: `test_async_sync_equivalence.py` entry, rows compared as sets; inputs that
  finish at different times; an input with zero rows.
- **head and preview**: compute nothing (no function called), show rows of the inputs'
  heads.
- **Provisional**: building or loading warns once; golden cases declare `Union`.
