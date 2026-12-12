# A whole pipeline used as one pod (ITL-2233)

Status: spec for developer review, 2026-12-10. No implementation. Nothing in this spec moves
a hash, a stored path, a saved format or a golden value.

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

The recommendation, in one line: **a pipeline pod is a macro.** Applying it records the inner
pipeline's steps in the outer pipeline, over the streams it is given, exactly as if the user
had written those steps by hand. There is no pipeline-pod node, no new hash recipe and no new
storage. The rule the implementation is tested against:

> The graph, every hash and every stored table of a pipeline that applies a pipeline pod equal
> those of the same pipeline with the inner steps written by hand. Only the node labels differ.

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
| Call label | The `label=` given when the pod is applied. It prefixes the labels of the inner steps |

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

This is the one model for pods with several outputs, shared with tag routing (ITL-2234,
`docs/dev/specs/itl-2234-tag-routing.md`):

| Point | Shared rule | Pipeline pod |
|---|---|---|
| Call result | One output: a stream. Several: `Outputs` (above) | Same |
| Nodes | One node per output; no node for the call itself | Same: each output is the inner step that produces it |
| Labels | `<call label>.<output name>`; a collision suffix applies to the call label, so all outputs of a call move together | Same; the other inner steps are `<call label>.<inner label>` |
| Identity of an output | The identity of the step that produces it | The inner step's own hashes (section 4.3); the output name enters no hash. For a primitive multi-output pod (ITL-2234) it is `(pod, argument group, ("output", name))` |
| Computation | Per output; sharing work between siblings is an optimization, never visible | Same |
| Save and load | Each output saved as its producing node | The inner step as written by hand; no pod config is saved |

`label=` is required when the pod is applied inside a `PipelineJob` or `Pipeline` with more
than one pipeline pod call of the same pod, and optional otherwise (default: the pod's
`name`). Labels are section 4.4.

Applied outside a `with` block, the pod records into a fresh anonymous capture and returns the
same streams, as an operator applied outside a block does today.

### 3.3 Nesting

A pipeline that applies a pipeline pod can itself be made a pipeline pod. Expansion is
recursive: the innermost steps are recorded, with labels `outer.inner.step`. No depth limit
is needed; a pipeline cannot contain itself, because a pod holds a compiled pipeline.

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
3. Return the outer streams recorded for the output nodes.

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
| Several outputs | Several ordinary nodes | A node with several output streams: Orcapod has no such node kind today |
| Save and load | Nothing new | A new saved node kind, its config and loader |
| Sync and async | Nothing new | A new execution path in both orchestrators |
| Cost | A recording helper, labels, checks | A new node kind across the library |

The opaque node offers one thing expansion does not: the pod stays one box. Section 4.5 gives
that as display metadata, which enters no identity.

### 4.3 Identity

Because the recorded steps are the hand-written steps, the three chains (ITL-1559) need no
change:

| Hash | For an inner step recorded by the pod |
|---|---|
| `pipeline_hash` | The step's structure over its outer upstreams. Equal to the inner pipeline's own value only where the outer upstreams have the same pipeline hash as the inner slots (an outer slot or root source of the slot's Arrow schema) |
| `content_hash` | `H(pipeline_hash, source_chain)` over the outer sources |
| `node_hash` | `H(pipeline_hash, name_chain)`: the outer slot names, never the inner slot names (the inner slot is gone) |

The call label, the pod's name and the input and output names enter no hash. Two
consequences, both the hand-written behaviour:

- Applying one pod twice to the same inputs records the same steps: the second call adds no
  node, and its labels replace the first call's (the label rule of ITL-1559, section 2.2).
  Whether that should warn is open question Q4.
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
- If the step is already in the outer graph (same node hash, for example written by hand), the
  existing node keeps its node and takes the new label, as declaring the same computation
  again does today.

### 4.5 Grouping, for display only

Each recorded node gets a node attribute `pipeline_pod = (call label, pod name)`. The diagram
can draw the call as a box around its nodes, and `job.nodes` can be filtered by it. It enters
no hash and no stored path. It is saved with the job as display metadata; a loader that does
not know it ignores it.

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

A job that applied a pipeline pod saves as the job written by hand, plus the display
attribute of section 4.5. It loads with today's loader. The pod object itself is not saved;
a loaded job has no `PipelinePod`, only its expanded steps. Saving a `PipelinePod` on its own
(its pipeline, inputs, outputs) is `Pipeline.save` plus two lists; it is left out of the
first version.

### 6.5 Sync and async

Nothing new: the expanded steps are ordinary nodes, run by both orchestrators. The tests run
both paths (section 10).

### 6.6 Database scope

Inner steps store under the outer job's database and name, as hand-written steps do. A pod
made from a job does not carry the job's databases or name.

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
  (arguments, call forms, labels, the display attribute) may change; it says no hash or
  stored table depends on the pod.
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
```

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
```

## 10. Test plan

The core test is the equivalence of section 1, as a helper used by every case: build the
outer pipeline once with the pod and once by hand, and compare node hashes, pipeline hashes,
content hashes, system-tag column names, stored table paths, stored rows (sorted) and the
`RunSummary`, ignoring labels only.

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
| Repeat calls | Same pod, same inputs, two labels: one set of nodes, last label wins; same pod, different inputs: two sets sharing tables |
| Labels | Prefixing, renamed outputs, `_2` suffix on the call label moving every step of the call, nesting three deep |
| Storage | Shared result database: the outer run computes nothing the inner run alone stored; pipeline records are the outer job's own |
| Save and load | Save, load, run, compare with the unsaved job; display attribute round-trips and is ignored by hashes |
| Restrictions | A restricted source as a constant slot and as an input; one restriction per source identity across pod and hand-written steps |
| Provisional | `as_pod` warns once per process; no golden case needed |
| Templates | A pod with no inputs against `add_from_template` of the same job: same nodes |

## 11. Open questions and recommendations

| # | Question | Recommendation |
|---|---|---|
| Q1 | Accept a non-null input for a `T \| None` slot? | Not in the first version (section 5). Later, if needed, a declared-form step whose identity is decided then |
| Q2 | Drop an input's extra data columns, as `pod(a, b)` does for a function pod? | No, refuse. A pipeline's slots are a declared contract, and a hand-written select is one line. Revisit with ITL-1518 (auto select) |
| Q3 | Label separator `.`, and attribute access `job.prep.bmi`? | `.` (shared with ITL-2234) with `job.nodes["prep.bmi"]`; attribute access through a group view later, with the display attribute |
| Q4 | Warn when a repeat call records no new node (same pod, same inputs)? | No warning; it is the hand-written behaviour. Document it |
| Q5 | `PipelinePod.from_repository` in the first version? | Yes, as a thin call over the template loader; it is what makes "build larger pipelines from published smaller ones" work |
| Q6 | Should the pod ever keep one box in the graph? | No for identity (section 4.2). Yes for display, through the attribute of section 4.5 |
| Q7 | May an output be an input slot (pass-through)? | Yes; it records nothing and returns the input stream |
| Q8 | A pod made from a job: snapshot its bindings at `as_pod`, or read them at each call? | Snapshot at `as_pod`. A later rebind of the job does not change a pod already made |
