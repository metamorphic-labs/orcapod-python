# ITL-2234: route rows by tag values to one or more branches

Status: draft for developer review (2026-12-10). Spec only: nothing here is implemented.
The implementation follows the approved spec in its own issue.

Related: ITL-2233 (pipeline pod, `docs/dev/specs/itl-2233-pipeline-pod.md`), which needs the
same "several outputs" shape (section 3 is the model both specs share); ITL-1374 (`Filter`,
`docs/dev/specs/itl-1374-filter.md`); ITL-1336 (`Rejoin`); ITL-1219 (restrictions on
streams).

## In one paragraph

`stream.route({...})` sends each row to every branch whose condition on its **tags** holds,
and, when asked, sends the rows no branch takes to a named default branch. The call returns
an `Outputs` object: a read-only mapping from branch name to stream, with attribute access
(`routes.rgb`). Each branch is an ordinary single-output step of the graph, a filter over the
input with the branch's condition; the branches share one declaration, which is the step's
identity, and each branch adds its own name. A branch changes no row: values, types,
nullability, system tags (names and values), source info tokens and row order are the
input's. Routes are a set: their declaration order never changes a row, a hash, a stored path
or a column. The recommendation is the *family* shape (one declaration, one node per branch),
presented to the user as one call with several named outputs; it needs no change to job nodes,
stored layouts or either orchestrator.

## 1. The user's view, by example

A small synthetic stream with two tag columns and two data columns, used below:

```python
import pyarrow as pa
import orcapod as op
from orcapod import col

table = pa.table({
    "session":  ["s1", "s1", "s2", "s2", "s3", "s3"],           # tag
    "modality": ["rgb", "depth", "rgb", "ir", "depth", None],    # tag (str | None)
    "frame":    [b"\x01", b"\x02", b"\x03", b"\x04", b"\x05", b"\x06"],  # data
    "exposure": [1.0, 2.0, 1.5, 0.5, 2.5, 3.0],                  # data
})
frames = op.sources.ArrowTableSource(
    table, tag_columns=["session", "modality"], tag_only_columns=True,
    source_id="frames",
)
```

| What | Spelling | Branch: rows (session, modality) |
|---|---|---|
| two branches, rest dropped | `r = frames.route({"rgb": {"modality": "rgb"}, "depth": {"modality": "depth"}})` | `r.rgb`: (s1,rgb) (s2,rgb); `r.depth`: (s1,depth) (s3,depth) |
| with a default branch | `frames.route({...same...}, otherwise="rest")` | as above, plus `rest`: (s2,ir) (s3,None) |
| a row in several branches | `frames.route({"rgb": {"modality": "rgb"}, "s1": {"session": "s1"}})` | `rgb`: (s1,rgb) (s2,rgb); `s1`: (s1,rgb) (s1,depth) |
| conditions built with `col` | `frames.route({"color": col("modality").is_in(["rgb", "ir"]), "late": col("session") >= "s2"})` | `color`: (s1,rgb) (s2,rgb) (s2,ir); `late`: the four rows of s2 and s3 |
| a step label | `frames.route({...}, label="by_modality")` | job nodes `by_modality.rgb`, `by_modality.depth` |
| the operator form | `op.operators.Route({...}, otherwise="rest")(frames)` | the same `Outputs` |

Reading the result:

```python
r = frames.route({"rgb": {"modality": "rgb"}, "depth": {"modality": "depth"}},
                 otherwise="rest")
r.rgb                 # a stream
r["depth"]            # the same access by key
sorted(r)             # ['depth', 'rest', 'rgb']: iteration is in name order
rgb_out = embed(r.rgb)          # each branch is an ordinary stream: any step applies
```

Rules of the spelling:

- The routes are **one mapping** from branch name to condition. A condition is what
  `Filter` takes: a `Condition`, a bare `col(c)` of a boolean tag column, or a mapping of
  column equalities (`Condition.of`). There is no keyword form (`route(rgb=...)`): branch
  names would collide with `label` and `otherwise`, and a mapping states that the routes are
  a set.
- `otherwise=None` (the default) drops the rows no route takes. `otherwise="<name>"` adds a
  default branch of that name.
- A branch name is a Python identifier that does not start with `_` and is not an attribute
  of `Outputs` (`keys`, `items`, `values`, `get`): it is an attribute and part of a node
  label. Names are refused when the declaration is built (`ValueError` naming the name).
- An empty mapping is refused. One route is allowed (it is a router with one branch, and
  still returns `Outputs`; a plain `filter` is the one-output spelling).

## 2. Semantics

### 2.1 Tags only

A route reads tags only. Every column a condition names must be a user tag column of the
input; a data-tag is a tag and may be named. A data column, a system-tag, source-info,
context or meta column is refused at graph build (`InputValidationError` naming the branch,
the column and its role), on both paths. Routing by data values is out of scope (ITL-2234
scope); a user who needs it writes `filter` per branch, or promotes the column to a data-tag.

The conditions are checked as `Filter` checks them (`check_condition_columns` against the
Python schema at validation; Arrow widths, ranges and zones when applied; literals checked
against the column, never converted between kinds; ITL-1374 decision 15).

### 2.2 Which rows a branch has

- A named branch holds exactly the rows for which its condition is **true**: the rows
  `filter(condition)` keeps, in input order. Nulls follow `Filter`'s Kleene logic; floats its
  matching rule (`0.0` equals `-0.0`, NaN equals NaN).
- A row whose condition is true for several branches is in each of them (no first-match
  rule; see 2.4).
- The default branch holds the rows for which **no** route's condition is true: false or
  unknown for every route. This is not `filter(~(c1 | c2 | ...))`: under Kleene logic the
  negation of unknown is unknown, so that filter would drop a row with a null tag that the
  default branch keeps. Example above: `(s3, None)` is in `rest`.
- With no default branch, a row no route takes is in no output. `explain()` on a branch
  says what it keeps (its condition's `canonical_text()`, or "rows no route of `<label>`
  takes" for the default branch).

So, over the branches and the default branch, every input row appears at least once, and
exactly once when the routes do not overlap.

### 2.3 A branch changes no row

Each branch's output has the input's columns, types and nullability (a route on
`is_not_null` does not narrow `T | None`; `DropNulls` does), the input's system-tag columns
(names and values: rule 1, name-preserving), source info tokens with their types, data
context and row order. Rows are taken by an Arrow mask (`filter_mask.condition_mask`,
`Table.filter`), so every value passes through bit for bit; no Polars.
`OUTPUT_SCHEMA_IS_INPUT_SCHEMA = True` and `HEAD_FROM_INPUT_HEAD = True`, as for `Filter`.

### 2.4 Order never counts

Routes are a set (CLAUDE.md, "Order never counts, except where you give it"): the order of
the mapping's entries never changes a branch's rows, a hash, a stored path, a node label or a
column. The declaration is held sorted by branch name; `Outputs` iterates and prints in name
order. A "first match wins" mode would make the declaration order decide which branch a row
reaches; it is not offered. If exclusive routing is ever wanted, it is an explicit argument
(an ordered list of names, part of the identity) and an entry in `ORDER_EXCEPTIONS`, which
needs the developer's decision (open question Q4).

## 3. Several outputs: the shared model (with ITL-2233)

Every operator and pod has exactly one output stream today. Routing and the pipeline pod
(ITL-2233) both need several. Both specs use this one model:

1. **A call returns `Outputs`**, a read-only `Mapping[str, StreamProtocol]` with attribute
   access (`outs.rgb`, `outs["rgb"]`), iterated and shown in name order, never in
   declaration order. It has no tuple unpacking. A pod with one declared output keeps
   returning a plain stream.
2. **Each output is an ordinary stream** whose producer is the step and whose upstreams are
   the call's inputs. Its identity is the invocation's identity plus its output name:
   `(step, argument group, ("output", name))` for the pipeline identity, and the same for
   the content identity. Two outputs of one call never share a pipeline hash, a node hash or
   a stored table, and the name enters every hash downstream. The invocation itself is no
   stream and has no hash beyond its step's.
3. **One job node per output.** An output is a node like any other: its own stored table
   under its own pipeline hash, its own staleness, `run()`, `head()` and preview. Its default
   label is `<call label>.<output name>`, where the call label is the step's `label=` or its
   computed label; collision suffixes apply to the call label, so a call's outputs move
   together (`Route_1.rgb`, `Route_1.depth`). `job.nodes` is keyed by these labels. There is
   no node for the invocation.
4. **Computation is per output.** A node may compute its output without its siblings.
   Sharing one computation between sibling outputs is an optimization, never visible in rows,
   hashes or stored tables.
5. **Save and load.** Each output node is saved as a node with its step's config and its
   output name; a load rebuilds one step object per invocation, shared by its outputs.

**Agreed with ITL-2233** (`docs/dev/specs/itl-2233-pipeline-pod.md`): points 1, 3 (labels
and one node per output) and 4 hold for both. The shared rule for identity is: *each output's
identity is the identity of the step that produces it*. For a primitive step with several
outputs, such as a route, that is point 2, `(step, argument group, ("output", name))`, and
the step's config is saved as in point 5. A pipeline pod is a macro: each of its outputs IS
one of its inner steps, recorded by hand-written equivalence, so its identity, stored table
and save form are that inner step's own; the output name enters no hash, and there is no pod
config to save. Inner steps that are not outputs are labelled `<call label>.<inner label>`.
So the two shapes differ by design, not by disagreement, and there is no joint open
question.

## 4. Shape: one operator with several outputs, or a family of filters

| | A: one operator, several outputs | B: a family of branch filters, one declaration (recommended) |
|---|---|---|
| Graph | one node with N outgoing streams; a new node kind | N ordinary unary operator nodes over the same input |
| Job nodes, stored tables | a new multi-output job node; one cache or N per node | unchanged: one operator node per branch (`odb_v3` under the branch's pipeline hash) |
| Orchestrators | both learn a node with several output channels | unchanged: N readers of one input, which both already support |
| Async batch region | a new region node kind | each branch is a `ROW_BY_ROW` unary operator: joins the region as is |
| Run of one branch | runs the whole operator | runs only that branch (`node.run()` of `by_modality.rgb`) |
| Cost | input scanned once for all masks | input scanned once per branch (a mask per branch); a shared mask cache is an invisible optimization |
| User view | `Outputs` | `Outputs` (identical) |

**Recommendation: B.** Both shapes give the user the same call and the same `Outputs`; the
difference is only inside the graph. B needs no new node kind, no change to job nodes, stored
layouts, staleness, `load_only`, the sync orchestrator, the async orchestrator or its batch
region, and each branch can be run, cached, restricted and previewed on its own. The cost (a
mask per branch) is the cost of the filters a user writes today, and routing by tags reads
only tag columns. A, a true multi-output node, is worth its machinery only if a computation
must be shared between outputs (a pipeline pod's internal steps may be; ITL-2233 decides
whether it needs it; under model 3.4 it is an optimization either way).

Implementation sketch for B (names are proposals):

- `Route` (`core/operators/route.py`): the declaration. Holds the routes as a mapping sorted
  by name and `otherwise`. Calling it on one stream returns `Outputs` of `RouteBranch`
  streams. It is not itself an operator and is never a node.
- `RouteBranch(UnaryOperator)`: one branch. Holds its `Route` and its output name.
  `ROW_BY_ROW = True` (each output row is one input row; it applies its one `static_process`
  per record batch), `OUTPUT_SCHEMA_IS_INPUT_SCHEMA = True`, `HEAD_FROM_INPUT_HEAD = True`,
  `PROVISIONAL = True`, `DATA_TAGS_ISSUE = None`.
- `StreamBase.route(routes, /, *, otherwise=None, label=None) -> Outputs`.

## 5. Identity

Following model 3.2, a branch stream's identity is the step's identity plus its name:

- The step's identity is `("Route", routes, otherwise)`, where `routes` is the tuple of
  `(name, condition.canonical_form())` sorted by name, and `otherwise` the default branch's
  name or `None`. The condition's canonical form is already order-free (ITL-1374, 3.2).
- A branch adds `("output", name)`. The default branch is named by `otherwise`.
- **Content hash**: the pair of the pipeline hash and the source chain, as every downstream
  stream (`core/identity_chains.py`). **Pipeline hash**: the step identity, the input's
  pipeline hash, and the output name. **Node hash**: the pipeline hash with its name chain;
  the node label is `<call label>.<name>`.
- Two branches of one call never share a hash (their names differ), so the rule "never two
  distinct nodes with one node hash" holds without a tie-break, also for two branches with
  equal conditions.
- **System-tag column names** are the input's (rule 1). Both branches of one stream carry the
  same system-tag names, which is what `Rejoin` requires.
- Consequence of putting the whole declaration in every branch's identity: adding,
  removing or changing one route moves every branch's hashes and operator-cache paths, and
  those of every step downstream. Function results downstream are memoized by the input
  data hash (row hash), so they are found again in the result store and nothing is computed
  again; only pipeline rows are written under the new paths. The alternative (a named
  branch's identity is its own name and condition only; the default branch's is every
  condition) is open question Q2.
- **Stored-table scope per branch.** Each branch is its own operator node: with `LOG` or
  `REPLAY` it keeps its own operator cache (`odb_v3`) under its own pipeline hash; with
  `CacheMode.OFF` (the default) nothing is stored. No table is shared by sibling branches.
  Rows that reach two branches are stored once in each. A function pod after a branch keeps
  its function pipeline table under the branch's path; its results table is shared by input
  hash, as for any function pod.

## 6. Rejoining branches

Branches come back together in two different ways, and only one of them is `Rejoin`:

- **Pairing the branches' results row by origin row** (a diamond: route, process each
  branch, then combine what the branches made of the same origin row): `Rejoin` (ITL-1336).
  Branches keep the input's system-tag columns unchanged, so `Rejoin` accepts them. Because
  `Rejoin` is an inner join on the system tags, it pairs only rows that reached **every**
  branch it combines. A row that went to two branches is handled correctly: its two results
  share its system tags and are paired. A row that went to one branch only is left out.
- **Putting disjoint branches back into one stream** (route rgb and depth through different
  steps, then continue with all rows): a union (stack) of streams of one schema. No such
  operator exists. `Rejoin` of two disjoint branches is empty, and `Join` would double the
  system tags. This spec recommends a separate issue for a `Union` operator (open question
  Q5); until then a routed pipeline continues per branch.

Example (diamond, rows in both branches):

```python
r = frames.route({"all": col("session").is_not_null(),
                  "rgb": {"modality": "rgb"}})
thumbs = make_thumbnail(r.all)          # function pod, output data column "thumb"
colors = color_stats(r.rgb)             # function pod, output data column "stats"
both = op.operators.Rejoin()(thumbs, colors)   # rows of rgb frames, with thumb and stats
```

## 7. Restrictions (ITL-1219)

A restriction is not an operator (ITL-1218): it is attached to a source, chooses which rows
flow, and changes no identity. A route is a step of the pipeline with its own identity: it
is the pipeline counterpart, as `filter` is to `where`.

- A route over a restricted source is allowed; the restriction applies before the route,
  and `explain()` reports both.
- A branch that caches (`LOG`, `REPLAY`) over a restricted source is refused, like every
  caching operator node (`restrictions.refuse_restricted_operator_cache`, at the same points).
- A branch is never turned into a restriction, and a route is never pushed down to the
  source in version 1. Pushdown is the same question as for `Filter` (ITL-1374, section 5)
  and follows its answer.
- When restrictions reach general streams and edges (ITL-1219; restrictions live on edges,
  ITL-1472), a restriction on a branch's edge is a separate thing from the branch and
  composes with it as with any operator.

## 8. Save and load

- Each branch node is saved as an operator node of class `RouteBranch` with config
  `{"routes": {name: Condition.to_config()}, "otherwise": name | None, "output": name}`;
  `routes` is written sorted by name.
- A load rebuilds one `Route` per distinct saved declaration and invocation and gives each
  branch its name; two saved branches of one call share the rebuilt `Route` (equal by
  value in any case).
- Loading a branch whose `output` is not one of its declaration's names (or `otherwise`) is
  refused naming both. A read-only load (`PipelineJob.load(read_only=True)`) reads stored
  branch results like any operator node.
- Building or loading a `RouteBranch` issues `ProvisionalHashWarning` once per process.

## 9. Sync and async

- **Sync**: each branch node applies its mask to its input table (`condition_mask`, or for
  the default branch the mask "no route true"). A per-input cache of the masks inside the
  `Route` object is an optional optimization (model 3.4).
- **Async, rows**: `RouteBranch.async_execute` is the per-row form of the same rule,
  yielding exactly the rows of the sync path (types, nullability, column order, system tags,
  content hashes); it is added to `test_async_sync_equivalence.py`.
- **Async, record batches**: `ROW_BY_ROW = True`, so each branch's record-batch form is its
  `static_process` per batch; a branch whose input is a region node joins the batch region
  (ITL-1845) with no new code. The input channel has one reader per branch; `BatchStreams`
  is shared by the readers, as for any node read by several successors.
- The token-shape rule, the large-type normalization and the dictionary refusal are
  unaffected: a branch's table is a row subset of a valid stream.

## 10. Provisional status

`RouteBranch` is added to `PROVISIONAL_OPERATORS` with `"ITL-2234"` and sets
`PROVISIONAL = True`. Its golden cases declare it (`provisional=("RouteBranch",)`) and live
in the provisional golden files. The `Outputs` model (section 3) is provisional with it:
the label form `<call label>.<name>` and the `("output", name)` identity element may change
with ITL-2233's decision.

## 11. Open questions, with recommendations

- **Q1. Shape: A or B?** Recommendation: B (section 4), behind the shared `Outputs` model.
- **Q2. A named branch's identity: the whole declaration, or its own condition only?**
  Whole declaration (recommended): one rule, model 3.2 as is; adding a route moves every
  branch. Own condition only: adding a route moves only the default branch; but a branch's
  identity then differs from model 3.2, and two calls with one shared route give that
  branch one identity (correct, but a special case). Recommendation: whole declaration.
- **Q3. Default branch: on request (`otherwise=`) or always present?** Recommendation: on
  request; without it unmatched rows are dropped, which matches `filter`. A warning when
  rows are dropped is not proposed (it would read data at run time for a message only).
- **Q4. Exclusive routing (each row in at most one branch)?** Not offered (2.4). If wanted,
  recommend a run-time refusal `exclusive=True` (a row true for two routes raises, naming
  the branches) over an ordered first-match list, because the refusal keeps the routes a set.
  Recommendation: neither in version 1.
- **Q5. Union of branches.** Recommendation: a separate design issue for a `Union` operator
  (same user tags and data columns, same system-tag names; what to do with a row present in
  two inputs is its key question). Not part of ITL-2234.
- **Q6. Separator in node labels.** `<call label>.<name>` (recommended, shared with
  ITL-2233). The label and branch names must then not contain `.`; branch names are
  identifiers, so only the call label needs the check.
- **Q7. Should `filter` and `route` share one class?** No: a filter is one output and
  reads data too; a branch reads tags only. They share the condition machinery
  (`filter_mask`), not the class.

## 12. Test plan

Inputs: the several-items family (`tests/test_core/operators/several_items.py`): streams with
two or more tag columns and two or more data columns, a data-tag, a nullable tag, in more
than one arrangement (tag order, table layout).

- **Several branches**: three or more routes, with and without `otherwise`; overlapping and
  disjoint routes; one route; rows reaching two and three branches; rows reaching none
  (dropped, or in the default branch); a null tag reaching the default branch, and the same
  row absent from `filter(~(c1 | c2))` (2.2).
- **Order**: the routes mapping in at least two entry orders, conditions with operands and
  `is_in` values reordered, tag columns declared in two orders, two table layouts: equal
  rows, column types, system-tag names, content, pipeline and node hashes, node labels,
  stored paths. A case in `tests/test_core/test_order_invariance.py`.
- **No row changes**: for each branch, every value, type, nullability, system-tag name and
  value, source info token and its type, and row order equal those of the input's rows
  (compared with the input table's rows taken by index).
- **Tags only**: a condition on a data column, a source-info column, a system-tag column and
  a meta column is refused at graph build, sync and async; a data-tag is accepted.
- **Identity**: two branches of one call differ in every hash; adding a route moves every
  branch (Q2 as recommended); equal declarations in two calls give equal hashes; label
  collisions suffix both branches together.
- **Names**: invalid branch names (`_x`, `a.b`, `keys`, non-identifier), duplicate default
  name, an empty mapping are refused when the declaration is built.
- **Sync and async**: every case on both paths, rows equal; the record-batch region with a
  branch over a region source; `test_async_sync_equivalence.py` entry.
- **Rejoin**: a diamond over two overlapping branches pairs exactly the rows in both; disjoint
  branches rejoin to zero rows with the input's columns.
- **Restrictions**: a route over a restricted source; a caching branch over one is refused.
- **Save and load**: a job with routed branches saves, loads and runs with equal hashes and
  rows; a read-only load reads stored branch results; a mismatched `output` is refused.
- **Provisional**: building or loading warns once; golden cases declare it.
- **head and preview**: compute nothing, show the branch's rows of the input's head.
