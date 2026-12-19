# ITL-2235: merge several streams into one: `Union` and `Reunion`

Status: draft for developer review (2026-12-10; revised 2026-12-11 for two operators).
Spec only: nothing here is implemented. The implementation follows the approved spec in its
own issue.

The spec covers **two distinct operators, not two modes of one** (developer, 2026-12-11), as
`Join` and `Rejoin` are two operators:

- **`Union`** merges arbitrary streams of one user schema. Each input's system tags are
  folded into one canonical source-id and record-id pair (sections 3 and 4).
- **`Reunion`** brings routed branches of one stream back together. The inputs must have
  identical columns, system tags included. The output extends each system-tag column name,
  preserves source-id values, and wraps each record id with the input's name (section 5).

Both add the same new tag, holding the input's name, and share the interface (section 2),
the identity rules (section 6), the fixtures and the test plan (section 14).

Related: ITL-2234 (tag routing, `docs/dev/specs/itl-2234-tag-routing.md`, PR #759), whose
open question Q5 asks for this operator; ITL-2233 (pipeline pod,
`docs/dev/specs/itl-2233-pipeline-pod.md`, PR #758); ITL-1196 and ITL-1269 (`AddTags`);
ITL-1336 (`Rejoin`); ITL-1154 (record ids and folds); ITL-1564 (the derived-source lineage
fold).

## In two paragraphs

`Union(tag="modality")({"rgb": a, "depth": b})` puts every row of every input into one
output stream, without joining anything. The inputs are given as one mapping, keyed by the
value each input's rows receive in a new tag column (`modality` holds `"rgb"` on every row
of `a` and `"depth"` on every row of `b`). Every input has the same user tags and the same
data columns, with identical Arrow types. A row's data values, data types and source info
tokens pass through unchanged; the operator adds one tag (allowed: it synthesizes a tag,
never data, as `AddTags` does) and replaces each input's system tags with one canonical
source-id and record-id pair, whose record id is readable text naming the input and the
row's original system-tag pairs. The mapping is a set: the order of its entries never
changes a row, a hash, a stored path or a column.

`Reunion(tag="modality")({"rgb": r.rgb, "depth": r.depth})` takes branches that still carry
one stream's system tags (the outputs of a route, each processed by steps that keep system
tags) and puts their rows back into one stream. The inputs must have identical tag, data and
system-tag columns with identical Arrow types. `Reunion` extends the system-tag column
names and preserves the source-id values. Each record id becomes the structured text
`{"input":"rgb","record":"row_3"}`, so a row that reached two branches stays two distinct
rows. Together the two operators are the answer to ITL-2234's finding that
disjoint branches cannot be rejoined: route, process each branch, then reunion the branches
(when they kept their system tags) or union them (when they did not).

## Union, Reunion, Join and Rejoin compared

| | `Union` | `Reunion` | `Join` | `Rejoin` |
|---|---|---|---|---|
| What it does | stacks rows of several streams | stacks the rows of routed branches | pairs rows on shared tags | pairs rows of one origin row |
| Output rows | every row of every input | every row of every input | matching pairs | matching origin rows |
| Inputs | a mapping, name to stream | a mapping, name to stream | positional, commutative | positional, commutative |
| Columns required | same user tags and data columns, same types | same user tags, data and **system-tag** columns, same types | disjoint data columns | same system-tag columns, disjoint data columns |
| New tag | yes, the input's name | yes, the input's name | no | no |
| System-tag column names | one new pair, `::<union pipeline hash>` | each extended by `::reunion_v1` | each extended by `::<pipeline hash>:<position>` | unchanged |
| Source id values | the input's, or `union_v1:` fold of several | unchanged | unchanged | unchanged |
| Record id values | `{"input":...,"pairs":[...]}` | `{"input":...,"record":...}` in every record-id column | unchanged | unchanged |
| Rejoin with the unsplit original | no (system-tag names differ) | no (system-tag names differ) | n/a | yes |
| Data synthesized | never (a tag only) | never (a tag only) | never | never |

Which to use after a route: `Reunion` when every branch kept the input's system tags
(function pods, filters, selects, maps); `Union` when a branch changed them (a `Join` with
another source, a `GroupBy`, a `Batch`), since `Reunion` refuses inputs whose system-tag
columns differ.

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
| the same two sources, reunited | `Reunion(tag="modality")({"rgb": rgb, "depth": depth})` | accepted: two sources of one schema have the same system-tag column names (`::<S>`); six rows, source ids stay `arrow_table_v1:rgb_frames` and `arrow_table_v1:depth_frames`, record ids `{"input":"rgb","record":"row_0"}` and so on |

### 1.1 Route, process each branch, reunion back (with ITL-2234)

The shared fixture: one source `frames_all` with tags `session`, `camera`, `modality` and
data `frame`, `exposure`, routed by `modality` into disjoint branches.

```python
from orcapod.operators import Reunion

r = frames_all.route({"rgb": {"modality": "rgb"}, "depth": {"modality": "depth"}})

# Each branch holds one modality, so its modality tag is constant; drop it, process
# the branch, and let the reunion restore it.
rgb_done = enhance_color(r.rgb.drop_tag_columns("modality"))      # function pod
depth_done = fill_holes(r.depth.drop_tag_columns("modality"))     # function pod

back = Reunion(tag="modality")({"rgb": rgb_done, "depth": depth_done})
```

Both function pods return the same output columns (here `frame` and `exposure` again,
recomputed), so the branches have identical tag, data and system-tag columns: a route keeps
the input's system tags, and a function pod keeps its input's. `back` has every routed row
once (the routes are disjoint), with each branch's own processing. Its system-tag column
names extend `frames_all`'s by `::reunion_v1`, and its source-id values are `frames_all`'s.
The row that was `row_3` of `frames_all` and went to `rgb` has this record id:

```text
_tag_record_id::<S>::reunion_v1 = {"input":"rgb","record":"row_3"}
```

- Dropping the constant tag inside a branch keeps each branch's tag tuples unique (within
  the branch the tag has one value), and the reunion restores it. Without the drop the
  reunion needs another tag name: the new tag may not be named like an existing column
  (2.2).
- `Rejoin` refuses `back` alongside `frames_all` (the unsplit original) or a branch because
  their system-tag column names differ (5.3). The `"record"` member holds the original
  record id for provenance.
- With overlapping routes a row that reached two branches is two rows of `back`, told apart
  by the new tag and by `"input"` in their record ids.

### 1.2 Route, process, union back (a branch changed its system tags)

```python
r = frames_all.route({"rgb": {"modality": "rgb"}, "depth": {"modality": "depth"}})

rgb_done = enhance_color(r.rgb.drop_tag_columns("modality"))
# The depth branch is joined with a calibration source: its rows now carry two
# system-tag pairs, so its system-tag columns differ from the rgb branch's.
depth_cal = r.depth.drop_tag_columns("modality").join(calibration)
depth_done = apply_calibration(depth_cal)       # returns frame, exposure

back = Union(tag="modality")({"rgb": rgb_done, "depth": depth_done})
```

`Reunion` refuses these inputs (their system-tag columns differ); `Union` accepts them,
since it needs only the same user tags and data columns. Each row's system tags become the
union's one pair (section 4). `back` cannot be rejoined with `frames_all` or a branch:
its system-tag column names differ. This is expected (developer, 2026-12-11). The original
rows are still reachable: every record id names its input and the row's original
system-tag pairs (4.2).

ITL-2234 section 6 found that disjoint branches cannot be put back together with `Rejoin`
(an inner join on system tags, empty for disjoint branches) nor with `Join` (which doubles
the system tags), and that a union operator is needed. `Reunion` and `Union` are that
answer.

## 2. Interface

### 2.1 The operators

Both operators have one interface:

```python
Union(tag: str)                              # the operator, holding the new tag's name
Union(tag)(inputs: Mapping[str, Stream], *, label: str | None = None) -> Stream
Reunion(tag: str)
Reunion(tag)(inputs: Mapping[str, Stream], *, label: str | None = None) -> Stream
```

They are two operator classes (`core/operators/union.py`, `core/operators/reunion.py`),
not one class with a mode, as `Join` and `Rejoin` are two (developer, 2026-12-11). What
follows in sections 2.1 to 2.3 holds for both unless a row names one.

- `Union(tag="modality")` builds the operator. Its only argument is the new tag's name.
- Calling it takes **one mapping** from tag value to stream. There is no positional form
  (`Union(tag)(a, b)`) and no keyword form (`Union(tag)(rgb=a, depth=b)`): positions would
  let argument order decide which value a stream gets, and keywords would collide with
  `label` and restrict values to identifiers. A mapping states that the inputs are a set
  keyed by value.
- `process` takes the same mapping. `__call__` stays an alias of `process` (every operator's
  rule), with `label` as for any operator.
- No stream method: neither operator has a distinguished first input. Whether to offer
  module functions (`op.union({...}, tag=...)`) is open question Q7.

Names: `Union` (ITL-2234's Q5 used it) and `Reunion` (the counterpart of a route, as
`Rejoin` is the counterpart of a split for joins). `Merge` would be confused with
`MergeJoin`, which joins. Unlike SQL `UNION`, nothing is deduplicated: no two output rows
are equal anyway, since each carries its input's value (sections 3 and 5). Alternatives are
open question Q1.

### 2.2 The new tag

- **Name**: a non-empty `str`; refused when building the operator if reserved
  (`schema_utils.require_names_not_system`, which covers the `_` prefix, meta, system-tag
  and source-info names) or holding `::` (`require_names_without_separator`), as `AddTags`
  refuses its names. A name equal to any column of any input (a user tag, a data-tag, a data
  column) is refused at validation (`InputValidationError` naming the column and the
  inputs that hold it).
- **Values**: the mapping's keys (the inputs' names). Recommended for version 1: `str`
  only, non-empty, exactly `str` (no subclass). The tag is `large_string`, non-nullable. One
  rule for both operators (one helper beside them, shared).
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
| System-tag pairs | Both: each input has at least one complete pair (as many source-id as record-id columns, matched by name). A raw `ArrowTableStream` with no system tags is refused: its rows would have no lineage to record. `Union`: the inputs need not have the same system-tag columns or the same number of pairs. `Reunion`: every input has exactly the same system-tag column names, each with the same Arrow type (`large_string`) and field declaration; any difference is refused, naming the columns each input holds and the others lack, and pointing to `Union`. |
| Data context | One data context for every input (section 8). |
| Meta (`__`) columns | Not carried, as by every operator (`meta_columns.py`). |

Why identical columns (developer, 2026-12-11), for both operators: a union of inputs with different columns
would fill the missing cells with nulls that came from no input, which is data no input
holds. A user aligns the inputs first (select, drop, map) and the union never invents a
value.

## 3. Union: semantics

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
  (section 10); a stored table is a set of rows.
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

## 4. Union: system tags, record id and source id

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

## 5. Reunion: semantics, system tags and record ids

`Reunion` shares sections 2 (interface, new tag, what the inputs must agree on, with its
stricter system-tag rule) and 3.1 (rows, row order, column order). It differs from `Union`
only in what it does with the system tags.

### 5.1 System-tag column names and source-id values

- Append `::reunion_v1` to both column names of every input system-tag pair (identical
  across inputs by 2.3). This reserved block is introduced by `Reunion`, once per
  application, including when reuniting an already reunited stream. Appending the same
  block to both names preserves pair matching by name and keeps every pair in its original
  column positions. Preserve each column's Arrow type, nullability and field metadata.
- `output_schema()` applies the same name extension as execution. The fixed block gives
  reunions over the same input system-tag names compatible output names even when their
  branches were processed by different pipelines.
- Every source-id value passes through unchanged. It continues to name the data set the
  row came from.

### 5.2 Record ids: the input's name in a structured form

Every value of **every** record-id column (`_tag_record_id::...`) is replaced by the
canonical JSON of:

```json
{"input":"<the input's name>","record":"<the original record id>"}
```

- `"input"` first, then `"record"`; compact separators, no spaces, `ensure_ascii=False`:
  the canonical JSON `key_row_identifier` writes. Never a bare `::` suffix on the original
  id (developer, 2026-12-11): a structured form is readable, and splitting it never depends
  on what the original id holds (a key id holds `:` and quotes).
- An input with several pairs (the routed stream went through a `Join` before the route)
  has each of its record-id columns rewritten, each with the same `"input"` and its own
  original id.
- Built only in `core/sources/stream_builder.py`: a row function
  `reunion_row_identifier(input_value, record_id)` and a column function writing the same
  text for a whole column; a property test checks byte identity, as for key ids. The type
  stays `large_string`.
- A reunion over a reunion (route a reunited stream again, then reunion again) embeds the
  inner id as a string:
  `{"input":"late","record":"{\"input\":\"rgb\",\"record\":\"row_3\"}"}`. Each level
  is read back one at a time.

Why rewrite the record id at all: with overlapping routes (ITL-2234 allows a row in
several branches) or one stream under two names, two output rows would otherwise carry the
same system tags, breaking the uniqueness every stream holds. The `"input"` member keeps
them apart; the new tag alone does not, because system tags are what entry ids, record ids
of downstream sources and provenance traces read.

### 5.3 Uniqueness and Rejoin

- **System tags**: if each input's system tags are distinct per row, the output's are: two
  rows of one input differ in a preserved source id or a wrapped record id, and two rows
  of different inputs differ in `"input"`.
- **Rejoin with the unsplit original or a branch**: `Rejoin` raises `InputValidationError`
  for differing system-tag column names before matching rows. Record ids are opaque. A
  source could hold both `row_3` and `{"input":"rgb","record":"row_3"}` under one source id.
  The latter could also be the wrapped id of the former, so equality of the values alone
  could pair unrelated rows. Extending the names keeps those schemas distinct even in
  this case. A user can put the original's columns beside the reunited rows with `Join`
  on user tags.
- **Rejoin of two reunions**: two reunions of branches with the same names over one routed
  stream give the same record ids for the same origin row and branch, so `Rejoin` pairs
  them: route, process two ways per branch, reunion each way, rejoin the two reunited
  streams.
- **Provenance**: a trace steps from a reunited row to its branch row by removing the
  final `::reunion_v1` block from each system-tag name and reading `"record"` from each
  wrapped id. It steps from a union row by reading `"pairs"` (4.2).

### 5.4 Union or Reunion: why two operators

`Reunion` requires matching input system-tag schemas and preserves each lineage pair,
extending its column names and wrapping its record id. `Union` accepts any inputs of one
user schema and folds their lineage into one new pair. Two classes (as `Join` and
`Rejoin`) make the choice visible in the pipeline.

## 6. Identity

The two operators follow one rule; only their names in the identity differ.

- **Operator identity**: `("Union", tag, values)` and `("Reunion", tag, values)`, where
  `values` is the tuple of the mapping's keys sorted. `pipeline_identity_structure` is the
  same (it holds no data). A union and a reunion over the same inputs and names are two
  operations with two hashes.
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
  `Union` or `Reunion` (with the usual collision suffix) or `label=`.
- **System-tag column names**: `Union` names its one pair after its own pipeline hash
  (4.1). `Reunion` extends its input names with the fixed block in 5.1. A later `Join`
  extends those names as usual.
- A repeated input (one stream under two values) is two positions in the tuple; nothing is
  folded or deduplicated.
- **Stored-table scope**: an operator job node with `LOG` or `REPLAY` keeps its cache in
  `odb_v3` under the operator's pipeline hash, like every operator node; the cache's
  whole-row key (`_record_hash`) covers the new tag and the rewritten system tags.
  `CacheMode.OFF` (the default) stores nothing. A function pod after either operator keeps
  its pipeline table under its own path; its results are found by input data hash, so a row
  computed before the merge is not computed again after it.

## 7. Source info tokens and data-tags (both operators)

- Every source info token passes through unchanged, with its type: neither operator merges,
  folds nor creates a token. The new tag has no source info (no tag has).
- A data-tag of the inputs stays a data-tag, with its token; the new tag is plain
  (`DATA_TAGS_ISSUE = None`).
- Token column types must agree across inputs (2.3). The output's token column type is the
  shared type; never one input's chosen over another's.
- The token-shape rule (ITL-1491) holds: each output column is a concatenation of columns
  that already satisfy it under one type.

## 8. Data context (both operators)

One data context per datagram (ITL-1359). Recommendation: refuse inputs of different data
contexts (`InputValidationError` naming both keys and the inputs), checked from the inputs'
data context keys when the rows are read (sync) and from each input's rows (async).
Neither operator gathers rows into one, so each could keep each row's own context; but an
`ArrowTableStream` reports one context for its rows (`iter_data`, ITL-1359), and today only
`std:v1:default` exists. Refusing is the simple rule; it can be relaxed when a second data
context exists.

## 9. Restrictions (both operators)

- A union or reunion over restricted sources is allowed; each restriction applies before
  it, and `RunSummary` records each restricted slot as usual.
- A caching `Union` or `Reunion` node (`LOG`, `REPLAY`) over a restricted source is refused like every
  caching operator node (`restrictions.refuse_restricted_operator_cache`, at the same
  points).
- A pipeline keeps one restriction per source identity (`require_one_restriction`): two
  inputs over one table restricted two ways are refused, as for any pipeline.

## 10. Sync, async and head (both operators)

- **Sync** (`static_process`): validate (2.3); for each input in value order, read its table
  with system tags and source info, rewrite its system tags (`Union`: build the canonical
  pair columns with the two `stream_builder` column functions and drop the input's own
  system-tag columns; `Reunion`: rename both columns of each system-tag pair as in 5.1
  and rewrite each record-id column in place using the `stream_builder` column function
  of 5.2), add the new tag column (a constant `large_string` column, as `AddTags._constants`
  builds), and concatenate. Zero-row inputs contribute nothing. The zero-row output table
  (`typed_zero_row_table`) is the operator applied to the inputs' zero-row tables, as for
  every operator.
- **Async, rows** (`async_execute`): no barrier. Each input channel is read concurrently;
  each row is rewritten with the same rule (built from the row's Arrow tables, never from
  `as_dict()`) and sent on as it arrives. The rows equal the sync path's as a set (types,
  nullability, column order, system tags, content hashes); the arrival order is not the
  sync order, as for `Join`. Added to `test_async_sync_equivalence.py`, compared as sets.
- **Async, record batches**: version 1 keeps both operators on the row form. The record-batch
  region (ITL-1845) takes unary library operators only; `ROW_BY_ROW` is declared for
  operators whose one input's batches are each processed alone. Each union output row does
  come from one input row, so either operator could forward each input's batches with the rewrite
  applied; opening the region to N-ary row-by-row operators is a separate change (open
  question Q8).
- **head() and preview**: compute nothing. The head is built from each input's head in value
  order (no function, no poll), rewritten as above.
- Large-type normalization, the dictionary refusal and the token-shape rule apply at
  `ArrowTableStream.__init__`, as for every operator result.

## 11. Save and load

- Saved as an operator node of class `Union` or `Reunion` with config `{"tag": "<name>", "values":
  ["depth", "rgb"]}`; `values` sorted, aligned with the node's saved upstreams, which are
  saved in value order.
- A load rebuilds the operator and binds its upstreams by position in value order. A saved
  config whose `values` are not sorted, hold a repeat, or do not match the number of
  upstreams is refused naming the node.
- A read-only load (`PipelineJob.load(read_only=True)`) reads a stored union's or reunion's
  results like any operator node's.

## 12. Provisional status

`Union` and `Reunion` are both added to `PROVISIONAL_OPERATORS` with `"ITL-2235"` and set
`PROVISIONAL = True`: their record-id forms, system-tag names and `Union`'s fold label are
new and not yet proven. Building or loading either issues `ProvisionalHashWarning` once per
operator per process. Golden cases declare them (`provisional=("Union",)`,
`provisional=("Reunion",)`) and live in the provisional golden files. Both are added to
`tests/test_core/test_order_invariance.py` (a new operator fails there until it has a case)
and to the exported-operator lists.

## 13. Open questions, with recommendations

Questions marked "both" apply to `Union` and `Reunion` alike.

- **Q1. Names (both).** `Union` and `Reunion` (recommended; ITL-2234 Q5's name, no
  confusion with `MergeJoin`, and `Reunion` pairs with the route as `Rejoin` with a split).
  Alternatives: `Stack` / `Restack`, `MergeStreams` / `MergeBranches`.
- **Q2. Integer values (both).** Recommendation: `str` only in version 1. `int` would be
  safe if exactly `int` (not `bool`, which equals `1` as a key) in the `int64` range, giving
  an `int64` tag and a JSON number in the record id; add it when a use appears.
- **Q3. Nullability differing between inputs (both).** Recommendation: refuse (`T` against
  `T | None` is a type difference; the governing rule is no implicit widening). The
  alternative, the output nullable when any input is, changes no value but gives the
  non-nullable input's rows a field flag they did not declare.
- **Q4. `Union`'s system-tag column names.** One block, `::<P>` (recommended), or two
  blocks, `::<output schema hash>::<P>`.
- **Q5. Nesting (both).** Embed the inner record id as a string (recommended: one rule per
  operator, readable, reversible one level at a time), or flatten nested ids (one `pairs`
  list for unions, a list of inputs for reunions: shorter, but a second form of each id).
- **Q6. One input (both).** Allow (recommended): the result is the input with the tag and
  the rewritten system tags, a uniform rule that keeps a pipeline building a mapping of
  variable size working at size one. Refusing would make the one-entry case a special
  error.
- **Q7. Module functions (both).** `op.union({...}, tag=...)` and `op.reunion(...)` beside
  the operator forms. Not recommended for version 1 (no other operator has one).
- **Q8. Record-batch region (both).** Recommendation: row form in version 1; a separate
  issue for letting N-ary operators whose rows each come from one input row forward record
  batches.
- **Q9. Restoring an existing tag (both).** In section 1.1 the user drops the constant tag
  before the merge. A mode where the new tag may equal an existing tag whose value in each
  input is the input's name would need the operator to read and check tag values at run
  time. Recommendation: no; the drop is explicit and cheap.
- **Q10. `Reunion` and the source id.** Recommendation: unchanged (decided, 2026-12-11);
  listed only to record the alternative rejected: wrapping the source id too would make one
  data set appear under several ids.
- **Q11. `Reunion` over streams that were never one stream.** Two independent sources of
  one schema carry the same system-tag column names (`::<S>`, the schema hash), so
  `Reunion` accepts them (section 1). Recommendation: accept; the check is on columns, never
  on values, the rows stay distinct by `"input"`, and each row keeps its own source id, so
  nothing is wrong. Proving the inputs came from one routed stream would need a graph walk
  (a common ancestor through routes and system-tag-preserving steps); not proposed.

## 14. Test plan

One set of fixtures serves both operators: the routed source `frames_all` of section 1.1
(tags `session`, `camera`, `modality`; data `frame`, `exposure`), the two sources `rgb` and
`depth` of section 1, and the several-items family
(`tests/test_core/operators/several_items.py`): two or more tag columns and two or more
data columns, a data-tag, a nullable column, in more than one arrangement (tag order, table
layout). Every case runs for both operators where it applies, on the sync and the async
path.

Shared (both operators):

- **Several inputs, several orders**: two, three and four inputs; the mapping in at least
  two entry orders; inputs whose tag columns are declared in two orders and whose tables
  have two layouts. Equal rows, row order (sync), column types, system-tag names and
  values, content, pipeline and node hashes, stored paths. A case per operator in
  `tests/test_core/test_order_invariance.py`.
- **Swapped values**: the same two streams under swapped values give different rows (the
  tag) and different hashes.
- **Union against Reunion**: the same inputs and names give two different hashes.
- **Rows unchanged**: every data value, data-tag, type, nullability, source info token and
  its type equal the input row's (compared with the input table taken by index), including
  a `date64` off midnight, a `decimal256`, a logical type (`Path`) and a list column.
- **Uniqueness**: the same stream twice; overlapping routes (a row in two branches) give
  distinct record ids.
- **Refusals**: an empty mapping; a non-`str`, empty or subclassed value; a `bool`, `float`
  or `bytes` value; a reserved or `::` tag name; a tag name equal to a column of one input;
  differing user tags, data-tags or data columns; differing Arrow types (width, nullability
  at the top level and nested); differing token column types (`Batch(1)` beside a source
  of lists); an input with no system tags; inputs of two data contexts. Each names the
  column and the inputs, on both paths.
- **Identity and storage**: equal declarations in two pipelines give equal hashes; a `LOG`
  node stores in `odb_v3` under its pipeline hash and `REPLAY` reads it back; a function
  pod downstream finds earlier results by input hash.
- **Restrictions**: over a restricted source; a caching node over one is refused.
- **Save and load**: a job with each operator saves, loads and runs with equal hashes and
  rows; a read-only load reads stored results; a saved config with unsorted, repeated or
  mismatched values is refused.
- **Async**: `test_async_sync_equivalence.py` entries, rows compared as sets; inputs that
  finish at different times; an input with zero rows.
- **head and preview**: compute nothing (no function called), show rows of the inputs'
  heads.
- **Provisional**: building or loading warns once per operator; golden cases declare it.

`Union` only:

- **System tags**: inputs with one pair; inputs through a `Join` (two pairs) and through two
  joins (three pairs); an input from `Batch` and from `GroupBy` (folded pair); inputs with
  different numbers of pairs in one union. The output has exactly one pair, named `::<P>`
  with `<P>` equal to `merged.pipeline_hash().to_hex()`; the prediction equals
  `static_process(...).output_schema(...)`.
- **Record id**: the exact text for each case above (pinned strings); pairs in record-id
  column name order whatever the table layout; the row and column builders agree byte for
  byte (property test); a union over a union; reading the original rows back from the id.
- **Source id**: one pair keeps the value; several pairs give `union_v1:<hex>` equal to
  `fold_system_tag_values` over the values in column-name order.
- **Route then union** (section 1.2): one branch joined with another source, the other not;
  `Reunion` refuses the pair and `Union` accepts it: every routed row once, the original
  user-tag tuples, the processed data. `Rejoin` of the result with `frames_all` or a branch
  is refused (system-tag column names differ).

`Reunion` only:

- **System-tag schema**: both columns of each pair gain one `::reunion_v1` block in place.
  Arrow types, nullability, field metadata and source-id values are preserved.
  `output_schema` predicts the same names as execution.
- **Record id**: every record-id column rewritten to `{"input":...,"record":...}` (pinned
  strings), for an input with one pair and for a routed stream that went through a `Join`
  before the route (two record-id columns, both rewritten with the same `"input"`); a key
  record id holding `:` and quotes; the row and column builders agree byte for byte
  (property test); a reunion over a reunion.
- **Refusal of differing system tags**: a branch through a `Join`, a `GroupBy` or a
  `Batch` beside a branch that kept its system tags. For two different routed streams,
  use branches with identical user schemas and differing system-tag column names. The
  error names the columns and points to `Union`.
- **Route then reunion round trip** (section 1.1): route by a tag into disjoint branches,
  drop the tag, process each branch with a function pod, reunion back under the same tag
  name. Expect every row once, the original user-tag tuples and source-id values, the
  extended system-tag column names and the processed data. With overlapping routes, a
  row in two branches appears twice.
- **Rejoin**: in each case project the first input to the `frame` data column and the
  second to `exposure`, retaining user tags and system tags on both. Assert that `Rejoin`
  refuses the reunited stream with `frames_all` or with a branch because the system-tag
  names differ. Include a source with equal source ids and distinct record ids `row_3`
  and `{"input":"rgb","record":"row_3"}`, with `row_3` routed to `rgb`, so the refusal
  holds even when the wrapped id equals the other row's original id. `Rejoin` of two
  reunions of the same branches pairs every row with the same origin and branch.
