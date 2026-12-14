# A whole pipeline used as one pod (ITL-2233)

Status: spec for developer review, 2026-12-10; revised 2026-12-13 (composite pipeline node,
section 4.5). No implementation. Nothing in this spec moves a hash, a stored path or a golden
value. The saved-job format gains one provisional section (section 6.4).

## 1. Summary

Today a pipeline is reused inside another one by writing its steps again, or by copying them
into a job with `add_from_template` (ITL-2074). This spec adds a **pipeline pod**: a
`Pipeline` (or a job's blueprint) with named inputs and named outputs, applied to streams like
any other pod.

```python
prep_pod = prep.as_pod(inputs=["mice", "diets"], outputs=["bmi", "summary"])

with study:
    out = prep_pod(mice=cohort_a, diets=diet_table, label="prep")
    report_pod(out["summary"], label="report")
```

The recommendation has two layers:

1. **Execution: a pipeline pod is a macro.** Applying it records the inner pipeline's steps in
   the outer pipeline, over the streams it is given, exactly as if the user had written those
   steps by hand. These expanded steps are what runs, what is stored and what is hashed. No
   new hash recipe and no new storage.
2. **What the user sees: one composite pipeline node per application.** The application is
   kept as a *composite node* with named input ports and **several named outputs**. The
   diagram, job summaries and previews show it as one node, collapsed by default; a saved job
   records it and a loaded job shows it again. Each output *is* the inner node it exposes,
   seen through the composite, so its hashes are that inner node's hashes and reach back only
   to the inputs that output depends on. The composite itself has no hash and enters no
   chain, stored path or golden value.

The rule the implementation is tested against:

> The graph, every hash and every stored table of a pipeline that applies a pipeline pod equal
> those of the same pipeline with the inner steps written by hand. Only the node labels and
> the composite record (display and save metadata) differ.

This is the same rule the function pod's automatic column selection follows ("Calling a
function pod" in `CLAUDE.md`): a convenience never creates an identity of its own.

## 2. Terms

| Term | Meaning |
|---|---|
| Inner pipeline | The `Pipeline` the pipeline pod is made from |
| Outer pipeline | The `Pipeline` or `PipelineJob` in whose `with` block the pod is applied |
| Input | An inner slot named as an input of the pod. When the pod is applied, it is fed one outer stream |
| Output | An inner node named as an output of the pod. When the pod is applied, it gives one outer stream |
| Constant slot | An inner slot that is bound and not an input. It stays bound to its source in the outer pipeline |
| Call label | The `label=` given when the pod is applied. It prefixes the labels of the inner steps and names the composite |
| Expanded steps | The ordinary nodes the application records in the outer graph (section 4.1): the execution layer |
| Composite (pipeline) node | The user-facing record of one application: call label, pod name, input ports, named outputs, member steps (section 4.5). Not a graph node, no hash |
| Member | An expanded step recorded by one application, and so grouped by its composite |
| Port | An input port is a pod input (an inner slot name) with the outer stream fed to it; an output port is an output name with the inner node it exposes |

## 3. Interface

### 3.1 Making a pipeline pod

```python
from orcapod import Pipeline, SourceNode
from orcapod.operators import Join

prep = Pipeline("prep")
with prep:
    mice = SourceNode("mice", tag_schema=mice_tags, data_schema=mice_data)
    diets = SourceNode("diets", tag_schema=diet_tags, data_schema=diet_data)
    joined = Join()(mice, diets, label="joined")
    compute_bmi.pod(joined, label="bmi")
    summarize.pod(joined, label="summary")

prep_pod = prep.as_pod(inputs=["mice", "diets"], outputs=["bmi", "summary"])
```

`Pipeline.as_pod(*, inputs=None, outputs, name=None)` and
`PipelineJob.as_pod(*, inputs=None, outputs, name=None)` return a `PipelinePod`.

| Argument | Form | Meaning |
|---|---|---|
| `inputs` | `None` (default) | Every unbound slot is an input. A `Pipeline`'s slots are all unbound |
| | A list of slot names | Exactly these slots are inputs, in this order (the order used by positional calls, section 3.2). A bound slot may be named: its binding is replaced at each call |
| `outputs` | A list of node labels | These nodes are the outputs, named by their labels |
| | A mapping `{output name: node label}` | Outputs under names of the caller's choice |
| `name` | `None` or a string | A display name for the pod (diagram, errors). Defaults to the pipeline's name. Enters no hash |

Checks at `as_pod`, all before anything is recorded:

- Every name in `inputs` is a slot of the pipeline; every label in `outputs` is a node.
- `inputs` and `outputs` hold no repeated name.
- No unbound slot is left out of `inputs`. An unbound slot that is not an input has nothing to
  read, so the pod would have a branch that never runs. Refuse it (the user lists it, or binds
  it first on a job).
- An output may be a slot (the pod passes an input through). Allowed, since writing it by hand
  is allowed; it records no step.

A `PipelineJob` gives its compiled blueprint plus its current bindings: bound slots that are
not inputs become constant slots. A pod made from a job holds the job's blueprint and source
objects, never its job nodes, so applying it never puts another job's nodes into the outer job
(the ITL-1559 stopgap that refuses another job's nodes stays untouched, section 6.1).

### 3.2 Applying it

```python
with study:                                   # a PipelineJob or a Pipeline
    out = prep_pod(mice=cohort_a, diets=diet_table, label="prep")
    out["bmi"]          # a stream: the outer node "prep.bmi"
    out.summary         # attribute access for output names that are identifiers
```

| Call form | Rule |
|---|---|
| Keywords, `prep_pod(mice=a, diets=b)` | Always allowed. Keyword order never matters |
| Positional, `prep_pod(a, b)` | Allowed only when `inputs` was given as an explicit list; position `i` feeds `inputs[i]`. Refused when `inputs=None`: "every unbound slot" has no order the user chose |
| Mixed | Allowed as in Python: positions first, then keywords; a slot fed twice is refused |
| Missing or unknown input | Refused, naming the slot |

The result:

- A pod with one output returns its stream, as an operator does.
- A pod with several outputs returns an `Outputs` object: a read-only `Mapping[str,
  StreamProtocol]` keyed by output name, with attribute access. Iteration and `repr` are in
  name order, never in the order the outputs were listed. It is not a tuple and cannot be
  unpacked, so no result depends on the listing order.
- Each stream in the result is the expanded inner node that produces that output (section
  4.5): `out["summary"]` and `job.nodes["prep.summary"]` are the same object.
- In both cases the application also records one composite node, reached by its call label:
  `job.composites["prep"]`. Its `outputs` attribute is the same `Outputs` mapping (also for a
  single-output pod, where it holds one entry), so `job.composites["prep"].outputs["summary"]`
  is the stream above.

Why `out["summary"]` (an `Outputs` mapping returned by the call) and not only
`node.outputs["summary"]`: the call result is the one shape shared with tag routing
(ITL-2234), it reads like any other pod call (`report.pod(out["summary"])`), and a mapping
keyed by name cannot be unpacked by position, so nothing follows the order the outputs were
listed. The composite's `outputs` is the same mapping for code that starts from the job
(after a load, for example).

This is the one model for pods with several outputs, shared with tag routing (ITL-2234,
`docs/dev/specs/itl-2234-tag-routing.md`):

| Point | Shared rule | Pipeline pod |
|---|---|---|
| Call result | One output: a stream. Several: `Outputs` (above) | Same |
| Nodes | One node per output; no graph node for the call itself | Same: each output is the inner step that produces it. The call is kept as a composite record (section 4.5), which is not a graph node |
| Labels | `<call label>.<output name>`; a collision suffix applies to the call label, so all outputs of a call move together | Same; the other inner steps are `<call label>.<inner label>` |
| Identity of an output | The identity of the step that produces it | The inner step's own hashes (section 4.3); the output name enters no hash. For a primitive multi-output pod (ITL-2234) it is `(pod, argument group, ("output", name))` |
| Computation | Per output; sharing work between siblings is an optimization, never visible | Same |
| Save and load | Each output saved as its producing node | The inner step as written by hand, plus the composite record (section 6.4) |

`label=` is required when the pod is applied inside a `PipelineJob` or `Pipeline` with more
than one pipeline pod call of the same pod, and optional otherwise (default: the pod's
`name`). Labels are section 4.4.

Applied outside a `with` block, the pod records into a fresh anonymous capture and returns the
same streams, as an operator applied outside a block does today.

### 3.3 Nesting

A pipeline that applies a pipeline pod can itself be made a pipeline pod. Expansion is
recursive: the innermost steps are recorded, with labels `outer.inner.step`. No depth limit
is needed; a pipeline cannot contain itself, because a pod holds a compiled pipeline.
Composites nest the same way: applying `outer_pod` records a composite `outer` whose members
include a child composite `outer.prep` (section 4.5).

## 4. What applying the pod does (expansion)

### 4.1 The procedure

1. Check every input stream against its slot (section 5).
2. Walk the inner pipeline's compiled DAG in topological order. For each inner step, record
   the same pod (the same operator object configuration, the same function pod) over the
   outer streams that stand for its inner upstreams:
   - an input slot stands for the outer stream given for it;
   - a constant slot stands for its bound source, captured as an outer slot of the same name
     (the ordinary capture of a source; name collisions follow the existing rules);
   - an inner step stands for the outer stream recorded for it in this walk.
3. Record the composite (section 4.5): call label, pod, input ports, output ports, members.
4. Return the outer streams recorded for the output nodes.

Recording goes through the outer pipeline's ordinary `_record_invocation` path, so every rule
of capture applies unchanged: one source object per content hash (ITL-1469, or source
equivalence once ITL-1553 lands), one restriction per source identity, the ITL-1559
stopgaps, unique node hashes, label replacement.

The walk reuses the restoration code of `add_from_template` (ITL-2074) where it can: both
rebuild a saved or compiled graph's steps in another pipeline. The difference is only what
stands for an inner slot (section 6.3).

### 4.2 Why expansion, not one opaque node

| Question | Expansion (recommended) | One opaque node |
|---|---|---|
| New hash recipes | None | A pipeline-pod label (`pipeline_pod_v1`), its preimage, a hash site inventory row, golden cases |
| Hashes of the inner computation | The hand-written ones | New ones; they would still have to commit to the whole inner structure (Merkle), so they hold the same information plus a wrapper |
| Stored tables | The inner nodes' own tables, at the hand-written paths | New storage for the node's outputs, or the inner tables under a new scope |
| Reuse of results stored without the pod | As by hand (section 7) | None: every path moves |
| Provenance tracing | Works: every inner row is an ordinary node's row | The trace must learn to step inside the node |
| `job.nodes`, `node.run()`, `head()`, restrictions on edges, observers, diagram | Work on inner nodes as they are | Each must learn to see inside, or loses the inner steps |
| Several outputs | Several ordinary nodes, grouped by one composite record | A node with several output streams: Orcapod has no such node kind today |
| Save and load | The steps as written by hand, plus one provisional grouping record (section 6.4) that nothing needs to run | A new saved node kind, its config and loader |
| Sync and async | Nothing new | A new execution path in both orchestrators |
| Cost | A recording helper, labels, checks | A new node kind across the library |

The opaque node offers one thing expansion does not: the pod stays one box, also after save
and load. Section 4.5 gives exactly that, as a composite record over the expanded steps; the
record enters no identity, so every row of the "Expansion" column above still holds.

### 4.3 Identity

Because the recorded steps are the hand-written steps, the three chains (ITL-1559) need no
change:

| Hash | For an inner step recorded by the pod |
|---|---|
| `pipeline_hash` | The step's structure over its outer upstreams. Equal to the inner pipeline's own value only where the outer upstreams have the same pipeline hash as the inner slots (an outer slot or root source of the slot's Arrow schema) |
| `content_hash` | `H(pipeline_hash, source_chain)` over the outer sources |
| `node_hash` | `H(pipeline_hash, name_chain)`: the outer slot names, never the inner slot names (the inner slot is gone) |

The call label, the pod's name, the input and output names and the composite record enter
no hash. Consequences:

- Applying one pod twice to the same inputs would record the same steps. Written by hand,
  the second declaration adds no node and replaces the labels. With composites it would put
  one node in two composites, so it is refused (section 4.5, "One composite per node"; open
  question Q4).
- Order: the slot-to-stream mapping is by name. Positional calls are a spelling of that
  mapping (`inputs` is the explicit order the user gave), so identity never follows argument
  order. Order inside the pod follows the inner operators' own rules (`Join` commutative,
  `MergeJoin` by argument).

### 4.4 Labels

An inner step recorded by a pod is labelled `<call label>.<inner label>`, and an output step
`<call label>.<output name>` (the same when outputs are not renamed). Labels enter no hash, so
the choice of separator moves nothing.

- `job.nodes["prep.bmi"]` reaches it. Attribute access (`job.prep.bmi`) is open question Q3.
- When a label is already taken, the call label gets the first free suffix from `_2`
  (`prep_2.bmi`, `prep_2.summary`), so every step of one call moves together (the shared
  rule with ITL-2234).
- If a step the pod would record is already in the outer graph (same node hash, for example
  written by hand or recorded by another call), the call is refused (section 4.5).
- The composite is named by the call label alone (`prep`); the `_2` suffix applies to it too.
  A composite label and a node label never coincide: `prep` is a composite and `prep.bmi` a
  node, and a call label already used by a node is suffixed like any taken label.

### 4.5 The composite pipeline node

Developer direction (2026-12-13): the fully expanded DAG is what runs, but the human-visible
DAG keeps a pipeline as a single node, preserved through save and load. The composite is that
node. It lives beside the expanded graph, never in it.

**What it holds.** One `CompositeNode` per application:

| Field | Meaning |
|---|---|
| `label` | The call label (`prep`, or `outer.prep` when nested) |
| `pod_name` | The pod's `name` (section 3.1); with `pod_version` when the pod came from a repository (section 6.3) |
| `pod` | The `PipelinePod` object, or `None` after a load that cannot rebuild it (section 6.4) |
| `inputs` | Input ports: `{input name: outer stream}` for every pod input (the inner slot names), in name order. Constant slots are listed apart, as `constants: {slot name: outer slot}` |
| `outputs` | Output ports: an `Outputs` mapping `{output name: inner node}`. A pass-through output (an input slot named as an output, Q7) maps to the outer stream fed to that input, which is not a member |
| `members` | The expanded steps this application recorded, including the output nodes. Child composites are found by their `parent` |
| `parent` | The enclosing composite, or `None` |

It is reached by `job.composites[label]` (also on a `Pipeline`). `job.nodes` is unchanged:
it lists every expanded step under its own label (`prep.joined`, `prep.bmi`,
`prep.summary`), so every inner step stays addressable, runnable and traceable, and nothing
that iterates `job.nodes` meets an object that is not a node. Whether `job.nodes["prep"]`
should also resolve to the composite is open question Q9 (recommendation: no).

**Outputs proxy the inner node's hash chain.** An output port does not wrap its inner node:
it *is* that node. So, with no code of its own:

- `out["bmi"].content_hash()`, `.pipeline_hash()` and `.node_hash()` are the inner node
  `prep.bmi`'s;
- a downstream step over `out["bmi"]` is recorded over `prep.bmi` and hashes exactly as over
  the expanded inner node, and as over the same step written by hand;
- each output's chains reach only the inputs reachable from it in the inner DAG, not every
  input of the pod.

Example: a pod whose outputs depend on different inputs.

```python
two = Pipeline("two")
with two:
    mice = SourceNode("mice", ...)
    diets = SourceNode("diets", ...)
    compute_bmi.pod(mice, label="bmi")                  # reads mice only
    diet_stats.pod(diets, label="diet_stats")           # reads diets only
    Join()(mice, diets, label="both")                   # reads both
two_pod = two.as_pod(outputs=["bmi", "diet_stats", "both"])

with study:
    out = two_pod(mice=cohort_a, diets=diets, label="two")
```

| Output | Inputs its chains reach | Changes when |
|---|---|---|
| `out.bmi` | `mice` (`cohort_a`) | `cohort_a` is rebound or changes identity; never when `diets` does |
| `out.diet_stats` | `diets` | `diets` changes; never when `cohort_a` does |
| `out.both` | `mice` and `diets` | either changes |

So rebinding `cohort_a` moves the content hashes of `two.bmi` and `two.both` and of
everything downstream of them, and leaves `two.diet_stats` and its downstream steps (and their
stored records) untouched, exactly as with the steps written by hand. The composite does not
merge its outputs' chains.

**The composite has no identity in any chain.** No `content_hash`, `pipeline_hash` or
`node_hash` of its own, no label constant, no hash site, no stored table, no golden value.
What identifies it, for display and for save and load only, is its call label (unique among
the job's composites, like a node label) and the pod name and version it shows. None of these
enters a hash.

**One composite per node.** At each nesting level a node belongs to at most one composite,
so the collapsed view is a tree and every node is drawn once:

- A call that would record a step already in the outer graph (same node hash: the same pod
  applied twice to the same inputs, a step written by hand before, or two pods sharing an
  identical step over the same upstreams) is refused before anything is recorded, naming the
  step, its existing label and the call. This is the node-hash-uniqueness rule seen from the
  composite: an output is the one node with that hash, never a second node, so it can be
  claimed by only one application. Hand-written equivalence still holds for every call that
  is accepted. Allowing shared steps is open question Q4.
- A step written by hand later over the same upstreams with the same configuration is the
  same node (same node hash) and keeps its composite; the new label is refused for a member
  (its label stays `<call label>.<inner label>`), so the composite's view never changes under
  it.
- A child composite's members are members of its parent; nothing else is shared.

**Nesting.** A composite inside a composite is recorded when an outer pod's inner pipeline
itself applied a pipeline pod. Labels compose (`outer.prep`), and `parent` links them. The
collapsed view expands level by level (section 6.7).

## 5. Schema rules

The pipeline determines every node's schema, so an input stream must fit its slot's declared
schema. The check is the column part of `SourceNodeBase.validate`:

| Rule | Same as bind? |
|---|---|
| Tag and data columns: same names, same roles (tag, data-tag, data) | Yes |
| Each column's declared Python type, and its Arrow type compared by `hash_schema` | Yes |
| Column order not compared | Yes |
| A non-null column where the slot declares `T \| None` | **No: refused** (below) |
| An extra column | Refused (as bind). Open question Q2 asks whether to drop it as a function pod call does |
| Exactly one source-id and one record-id system-tag column | **No: not required.** Nothing is bound; the inner steps consume the stream as it is, and a joined stream is a valid upstream for any step |

Why the nullability rule differs: a bind gives the source's rows in the slot's declared form
(`_DeclaredForm`), so the slot's nullable schema is what downstream nodes see. Expansion binds
nothing: the inner steps read the outer stream as it is. A non-null input would give the
inner steps a non-null schema and so other pipeline hashes and stored paths than the inner
pipeline declares. Refusing it keeps "the pipeline determines every node's schema". The
remedy, if wanted later, is a declared-form step (Q1).

The input's schema is read from its typed zero-row table, never from rows (ITL-912). An input
whose Arrow types are not known yet (an unbound outer slot declared with Python types) is
checked by Python types and by the Arrow types its declaration means, as for any slot.

`validate` is split so that bind and the pipeline pod call one function for the columns, and
bind alone checks system tags and builds the declared form. One error class:
`SourceSpecMismatchError`, naming the pod, the input slot and the column.

## 6. Interactions

### 6.1 Slot model (ITL-1559)

- Constant slots become outer slots by ordinary capture of their source. Two constant slots of
  two pods that hold one source share one outer slot (one source object per content hash).
- The composite's input ports are the pod's inputs, named by the inner slot names; the outer
  slots stay the outer job's own. Binding an outer slot that feeds an input port is an ordinary
  `bind` and moves exactly the outputs that reach it (section 4.5). Constant slots are outer
  slots too: they are drawn outside the composite, with an edge into it, and are not members
  (two composites may read one).
- The ITL-1559 stopgaps refuse another job's nodes and prebuilt streams over the job's own
  slots. A pod never carries job nodes (section 3.1), and the streams it is given are checked
  by the same capture code as any stream, so no stopgap changes.
- When the slot model lands ("`g.pod(source)` derives a slot"), a pod input fed a bare source
  becomes an outer slot like any other source passed to a step.

### 6.2 Source equivalence (ITL-1553, spec in PR #757)

No change of its own. Constant slots of two pods that hold equivalent but distinct source
objects are accepted once ITL-1553 lands, and refused until then, as for any two captures.

### 6.3 Templates and publishing (ITL-2074)

`add_from_template` copies a saved job's steps and source assignments into a job. A pipeline
pod applied with no inputs does the same in effect: every slot is a constant slot. The two
share the restoration walk; they differ in labels (`_2` suffixes against the call label
prefix) and in what an input slot stands for.

Loading a publication as a pod is a small addition on top:

```python
prep_pod = PipelinePod.from_repository(repo, ("examples", "prep"), ver=3,
                                       inputs=["mice"], outputs=["bmi"])
```

It loads with the saved-job loader (installed callables, no function identity check,
ITL-2076 for drift) and calls `as_pod`. Open question Q5 asks whether it is in the first
version.

### 6.4 Save and load

A job that applied a pipeline pod saves its expanded steps as the job written by hand, and
beside them one new top-level section, `composites`, with one record per composite:

```json
"composites": {
  "prep": {
    "pod_name": "prep",
    "pod_version": null,
    "repository": null,
    "parent": null,
    "inputs": {"diets": "<node key of the outer upstream>", "mice": "<node key>"},
    "constants": {},
    "outputs": {"bmi": "<node key of prep.bmi>", "summary": "<node key of prep.summary>"},
    "members": ["<node key of prep.joined>", "<node key of prep.bmi>", "<node key of prep.summary>"]
  }
}
```

Nodes are referenced by the saved graph's own node keys, as the `edges` section references
them; maps are in name order and `members` sorted, so the record is independent of recording
order. The record holds no hash value of its own and no saved form of the inner pipeline.

Load rebuilds every expanded step as today, then every composite from its record, so a loaded
job shows the same collapsed DAG and `job.composites["prep"].outputs["summary"]` is the loaded
`prep.summary` node. Load checks the record against the graph (every key exists, outputs are
members or the upstream of a pass-through input, a node is in at most one composite per level, parents form a tree) and refuses an
inconsistent record, naming the composite.

The `PipelinePod` object is rebuilt only when the record names a repository publication
(`repository` and `pod_version`, from `PipelinePod.from_repository`) that the loading process
can read; otherwise `composite.pod` is `None`, and the composite still shows, runs (through its
member nodes) and saves again unchanged. A read-only load (`PipelineJob.load(read_only=True)`)
rebuilds the composites from their records and never rebuilds a pod. In every case the
expanded steps alone are sufficient to run the job: a loader that drops the `composites`
section (or a job whose record was removed) runs, hashes and stores identically, and only
shows the expanded DAG.

Saving a `PipelinePod` on its own (its pipeline, inputs, outputs) is `Pipeline.save` plus two
lists; it is left out of the first version (open question Q10).

### 6.5 Sync and async

Nothing new: the expanded steps are ordinary nodes, run by both orchestrators. The tests run
both paths (section 10).

### 6.6 Database scope

Inner steps store under the outer job's database and name, as hand-written steps do. A pod
made from a job does not carry the job's databases or name.

### 6.7 Display, run and head

**Diagram.** `diagram()` draws each top-level composite as one node labelled with its call
label and pod name, with one input port per pod input and one output port per output name;
edges from outer streams enter at input ports, and downstream steps leave from output ports.
Collapsed is the default. `diagram(expand=...)` opens composites: `expand=["prep"]` opens
`prep` (its members drawn inside a box, child composites still collapsed),
`expand=["outer", "outer.prep"]` opens two levels, and `expand=True` opens everything (the
expanded DAG of today). The existing `collapse=` option (folding joins and selections into
edges) is separate and applies inside an opened composite as elsewhere. The diagram stays "In
development".

**Job summaries and previews.** `RunSummary` keeps its per-node data (the execution layer is
unchanged). Its printed form and the job's notebook preview list a collapsed composite as
one entry with its outputs' states (and the counts of its members' states), expandable the
same way. A highlight (a trace's path) that passes through a collapsed composite highlights
the composite and the ports it enters and leaves by.

**Run, head, state.** A composite output's `run()`, `head()`, `as_source()` and staleness are
its inner node's, because it is that node. The composite has no `run()` or `head()` of its own
in the first version (open question Q11); `job.run()` runs its members as any nodes.

**Restrictions on edges.** Restrictions stay on the expanded edges and sources; the composite
adds none and changes no restriction rule (one restriction per source identity). A collapsed
input port shows a restriction marker when any expanded edge it stands for carries one.
Restricting "at the port" is not offered: a port can stand for several edges.

## 7. Storage and reuse

| Stored data | Reused from a run of the inner pipeline alone? |
|---|---|
| Function results (result tables, keyed by the function and the input data hash) | Yes, when both jobs use one result database (`result_database`), whatever the structure around the function |
| Function pipeline records, operator caches, side-effect logs | No: they are the job's own, under its database and name. Within one outer job, reused across runs as any node's |

So the answer to "does the outer run reuse what the inner pipeline stored alone" is what it is
for hand-written steps: computations are reused through a shared result database; per-job
records are not. No special case.

Two applications of one pod to different inputs inside one outer job share function results
the same way, and keep their own pipeline records (different content hashes, one table per
pipeline hash).

## 8. Provisional status

The pipeline pod adds no hash recipe, so it needs no golden entry and is not an operator,
source or pod kind in the provisional lists. Its interface is new and may change:

- `PipelinePod` construction (`as_pod`, `from_repository`) calls
  `utils/provisional.warn_provisional_use("PipelinePod", message, record_identity=False)`,
  as `PipelineJob.load(read_only=True)` does (ITL-1966). The warning says the interface
  (arguments, call forms, labels, the composite node and its saved record) may change; it says
  no hash or stored table depends on the pod.
- The `composites` section of a saved job is provisional with the pod: its layout may change
  in a later version. Loading a job whose file has a `composites` section issues the same
  warning once per process. Since the expanded steps are sufficient to run, a later loader
  that cannot read an older record may drop it with a warning; the job still runs identically.
- No entry in `PROVISIONAL_OPERATORS`, `PROVISIONAL_SOURCES` or `PROVISIONAL_PODS`: those
  mark identities, and the pod has none. Steps inside it that are provisional (a `GroupBy`, a
  `DerivedSource`) warn as they do when written by hand.
- The pod is documented in the user docs with the "In development" caution the diagram
  uses.

## 9. Examples

**Several inputs, several outputs, in a job.**

```python
study = PipelineJob(name="study", database=db)
with study:
    out = prep_pod(mice=cohort_a, diets=diets, label="prep")
    report.pod(out["summary"], label="report")
study.run()
print(sorted(study.nodes))
# ['diets', 'mice', 'prep.bmi', 'prep.joined', 'prep.summary', 'report']
print(sorted(study.composites))
# ['prep']
print(sorted(study.composites["prep"].outputs))
# ['bmi', 'summary']
assert out["summary"] is study.nodes["prep.summary"]
assert out["summary"].node_hash() == study.nodes["prep.summary"].node_hash()
```

The collapsed view (default `study.diagram()`), as text:

```
mice  ──▶ (mice)  ┌ prep [prep] ─────────┐ (summary) ──▶ report
diets ──▶ (diets) │                      │ (bmi)
                  └──────────────────────┘
```

`study.diagram(expand=["prep"])` draws `prep.joined`, `prep.bmi` and `prep.summary` inside the
box. The saved file holds the expanded steps as written by hand plus:

```json
"composites": {"prep": {"pod_name": "prep", "pod_version": null, "repository": null,
  "parent": null, "inputs": {"diets": "<diets>", "mice": "<mice>"}, "constants": {},
  "outputs": {"bmi": "<prep.bmi>", "summary": "<prep.summary>"},
  "members": ["<prep.bmi>", "<prep.joined>", "<prep.summary>"]}}
```

After `PipelineJob.load`, `sorted(job.composites)` is `['prep']`, the diagram is the same
collapsed view, and `composite.pod` is `None` (the pod was not from a repository).

**Same pod, two cohorts.**

```python
with study:
    a = prep_pod(mice=cohort_a, diets=diets, label="prep_a")
    b = prep_pod(mice=cohort_b, diets=diets, label="prep_b")
```

`diets` is one outer slot. `prep_a.bmi` and `prep_b.bmi` are two nodes (different content and
node hashes) with one pipeline hash, so they share one pipeline table and one result table.

**A constant slot.**

```python
ref = PipelineJob.from_pipeline(prep, database=db, sources={"diets": diets})
enrich = ref.as_pod(outputs=["bmi"])      # inputs=None: "mice", the one unbound slot
with study:
    enrich(cohort_c, label="enrich")      # refused: inputs=None has no positional order
    enrich(mice=cohort_c, label="enrich") # "diets" stays bound to its source
```

**Nesting.**

```python
outer = Pipeline("outer")
with outer:
    out = prep_pod(mice=SourceNode("m", ...), diets=SourceNode("d", ...), label="prep")
    final.pod(out["bmi"], label="final")
outer_pod = outer.as_pod(outputs=["final"])
with study:
    outer_pod(m=cohort_a, d=diets, label="outer")
# labels: outer.prep.joined, outer.prep.bmi, outer.prep.summary, outer.final
# composites: outer (parent None), outer.prep (parent outer)
```

Collapsed, the diagram shows one node `outer` with ports `m`, `d` and `final`;
`expand=["outer"]` shows `outer.prep` (still one node, ports `mice`, `diets`, `bmi`,
`summary`) and `outer.final` inside it; `expand=True` shows every step.

## 10. Test plan

The core test is the equivalence of section 1, as a helper used by every case: build the
outer pipeline once with the pod and once by hand, and compare node hashes, pipeline hashes,
content hashes, system-tag column names, stored table paths, stored rows (sorted) and the
`RunSummary`, ignoring labels and the composite record only.

| Area | Cases |
|---|---|
| Equivalence | Two inputs, three outputs (a function output, an operator output, a pass-through slot), two tag and two data columns; on a `Pipeline` and a `PipelineJob`; sync and async |
| Order | Keywords in both orders; positional against keyword; `inputs` listed in both orders (same hashes, positional binding follows the list); `outputs` listed in both orders (same result mapping); an input stream with its columns in another order and tag order |
| Roles | Input slots with a plain tag, a data-tag and data columns |
| Inner operators | `Join` (commutative) with both inputs of one schema, swapped; `MergeJoin` (ordered) keeps argument order of the inner pipeline |
| Schema refusals | Missing column, extra column, wrong role, wrong Arrow width, non-null into `T \| None`, unknown or missing input name, positional with `inputs=None`, slot fed twice; each names pod, slot and column |
| Accepted inputs | A joined stream (several system-tag columns); an outer slot; an operator output; an unbound outer slot in a `Pipeline` |
| `as_pod` refusals | Unknown slot or label, repeats, an unbound slot not an input |
| Constant slots | Two pods sharing one constant source; two distinct sources with one slot name (refused, existing error); distinct objects with one content hash (refused until ITL-1553) |
| Repeat calls | Same pod, same inputs, two labels: second call refused before recording, naming the step and both labels; a step written by hand first, then a call that would record it: refused; same pod, different inputs: two composites sharing tables |
| Labels | Prefixing, renamed outputs, `_2` suffix on the call label moving every step of the call, nesting three deep |
| Storage | Shared result database: the outer run computes nothing the inner run alone stored; pipeline records are the outer job's own |
| Composite outputs | Each output `is` its inner node; its three hashes equal the inner node's and those of the hand-written step; a downstream step over an output hashes as over the hand-written node; single-output pod returns the stream and still records a composite |
| Per-output inputs | The section 4.5 pod (outputs over `mice` only, `diets` only, both): rebinding each outer slot moves exactly the outputs that reach it and their downstream steps, and no stored record of the others |
| No composite identity | Changing the call label, pod name or output names moves no hash, stored path or row; no new hash site in the inventory test |
| Save and load | Save, load, run, compare with the unsaved job; the `composites` section round-trips (same records, same collapsed view, outputs are the loaded inner nodes, a pass-through output included); save again gives the same bytes; a file with the section removed loads, runs and hashes identically; an inconsistent record (missing key, node in two composites, output not a member) is refused; read-only load keeps the composites with `pod=None`; a repository pod is rebuilt |
| Nesting | Composites three deep: labels, parents, members; save and load keeps the tree; `expand` opens one level at a time |
| Diagram | Collapsed by default with named ports; `expand=[label]`, `expand=True`; `collapse=` inside an opened composite; restriction marker on a port; a trace highlight through a collapsed composite; summary and preview list the composite as one entry |
| Restrictions | A restricted source as a constant slot and as an input; one restriction per source identity across pod and hand-written steps |
| Provisional | `as_pod` warns once per process; loading a file with a `composites` section warns once; no golden case needed |
| Templates | A pod with no inputs against `add_from_template` of the same job: same nodes |

## 11. Open questions and recommendations

| # | Question | Recommendation |
|---|---|---|
| Q1 | Accept a non-null input for a `T \| None` slot? | Not in the first version (section 5). Later, if needed, a declared-form step whose identity is decided then |
| Q2 | Drop an input's extra data columns, as `pod(a, b)` does for a function pod? | No, refuse. A pipeline's slots are a declared contract, and a hand-written select is one line. Revisit with ITL-1518 (auto select) |
| Q3 | Label separator `.`, and attribute access `job.prep.bmi`? | `.` (shared with ITL-2234) with `job.nodes["prep.bmi"]`; attribute access through the composite later (`job.composites["prep"]` already reaches the group) |
| Q4 | A call that would record a step already in the graph (repeat call on the same inputs, a step written by hand, two pods sharing an identical step): refuse, or let the node belong to two composites? | Refuse in the first version (section 4.5): one composite per node keeps the collapsed view a tree and save/load simple. Sharing (a node drawn in two boxes) can be designed later if a real case needs it |
| Q5 | `PipelinePod.from_repository` in the first version? | Yes, as a thin call over the template loader; it is what makes "build larger pipelines from published smaller ones" work |
| Q6 | Should the pod ever keep one box in the graph? | Decided (developer, 2026-12-13): yes, as the composite node (section 4.5), preserved through save and load; never in identity |
| Q7 | May an output be an input slot (pass-through)? | Yes; it records nothing and returns the input stream |
| Q8 | A pod made from a job: snapshot its bindings at `as_pod`, or read them at each call? | Snapshot at `as_pod`. A later rebind of the job does not change a pod already made |
| Q9 | Should `job.nodes["prep"]` also resolve to the composite, or only `job.composites["prep"]`? | Only `job.composites`. `job.nodes` keeps holding nodes only (everything in it runs, hashes and traces); the composite is a different kind of object |
| Q10 | Save the inner pipeline's blueprint in the composite record, so any load can rebuild `composite.pod`? | Not in the first version: the record keeps grouping and ports only, which is all the collapsed view needs, and the pod is rebuilt only from a repository reference. Embedding the blueprint duplicates the steps and adds a second saved form to keep consistent |
| Q11 | Give the composite its own `run()` / `head()` (run or show every output)? | Not in the first version: each output is a node with its own `run()` and `head()`, and `job.run()` runs everything. Add `composite.run()` later as "run each output" if wanted |
| Q12 | Name of the user-facing object and mapping: `CompositeNode` and `job.composites`? | Yes. "Composite" says it groups other nodes; it is not called a node in `job.nodes` (Q9) |
