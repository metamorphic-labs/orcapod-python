# Step 3 capture boundary (ITL-1559)

Status: **final**, per the developer's answers of 2026-11-29 (section 11). The implementation
of step 3 (PR 662) follows this document. It extends `itl-1559-three-chain-hash.md` (the
three chains, the decisions and the step table). That document decides what happens inside a
graph. This one decides what happens when something enters a graph, and how a node is
referred to, keyed, identified and found.

## 1. Why this document exists

Step 3 keys the graph by `node_hash`. Four independent reviews of PR 662 failed it. Three of
them found a route that gives a wrong result without an error. Each time, something from
outside the graph (a node of another job, a prebuilt stream, a second slot on one source)
entered the graph and was merged with a different node. The last implementation round put a
rule inside the graph: a node's identity is its graph key. The remaining faults are at the
boundary, where things are captured. This document decides that boundary, as a table of
every way in and a few rules that produce the table.

Constraints already decided by the developer:

- No stored value moves in step 3. Run URIs, stored rows and saved bytes equal `main`'s,
  except the BL16 label numbering of section 2.2 of the three-chain document. The most
  recent explicit label rule waits for step 4 (Q6).
- D43: an implicit slot of a prebuilt stream is named `<label>:<digest of its content hash>`
  for now. Content-independent implicit names are ITL-1700.
- D31, amended on 2026-11-29 (Q4): `main` refuses a second object with an equal content hash
  (PR 577); step 3 keeps that refusal. One source object on two slots, which `main` accepts,
  is refused in step 3. Step 6 lifts both.
- Slot model direction (ITL-1559): `g.pod(source)` derives a slot, registers it, and binds
  it if unbound; the node label names the slot.

## 2. Reference, key, identity, membership

This section is THE rule. Four questions are asked of a node, and each has its own answer.
They are never mixed.

**(1) Reference: how a user names a node.** A user refers to a node by its **label**:
`job.<label>` or `job.nodes[label]` (the run summary's `nodes_by_label` uses the same
labels). A label exists while a slot below is unbound, and a rebind does not change it.

**(2) Key: how a graph holds a node.** Inside one graph (a `Pipeline` or a `PipelineJob`),
nodes, edges and labels are held under the **graph key**, the node hash
(`node_hash_v1:<hex>`). The key is an implementation matter. It is fixed at capture and
never recomputed after a bind, a rebind or a recompile. It is never shown as a public
answer: `job.nodes` is keyed by label, as on `main`. The developer removed
`Pipeline.graph` and `PipelineJob.graph` on November 29, 2026. Use the public DAG
for topology and adjacency. Argument positions belong to the internal graph.

**(3) Identity: when two nodes are equivalent.**
- A **blueprint** node (a `Pipeline` node) is identified by its **node hash**: the same
  declaration (structure and slot names).
- A **job** node is identified by its **content hash**: the same computation over the same
  data. It is undefined below an unbound slot, it changes on a rebind, and it is what
  storage uses.

**(4) Membership.** On the public DAG and its vertex listing, `in` returns `True` for a
held vertex by object identity and raises `UndefinedGraphMembershipError` for a foreign
stream, node or invocation object. The label mapping accepts labels. DAG adjacency
resolves the receiving graph's own node objects by identity and raises `KeyError` for an
object from another graph.

**(5) Total identity: a follow-up, not part of step 3.** A node is pinned completely only by
three chains together: its structure (the pipeline hash), its source chain (which data) and
its name chain (which named slots). The **total identity** is
`H(pipeline_hash, source_chain, name_chain)`. Neither hash used today is enough on its own:

| Case | Content hash | Node hash | Total identity |
|---|---|---|---|
| Two slots `x` and `y` on one source, through one pod | Equal | Different | Different |
| Two instances of one blueprint on different sources | Different | Equal | Different |
| Two instances of one blueprint on one source | Equal | Equal | Equal |

The total identity is undefined while a slot below is unbound, like the content hash.

Step 3 does **not** introduce it: no new stored or saved hash before the developer decides.
Proposed design, for the follow-up issue (**issue to be filed by the coordinator**):
- Name: `total_identity()` on a node, a `ContentHash` labelled `total_identity_v1`, preimage
  `(pipeline_hash, source_chain, name_chain)`, defined beside the other chains in
  `core/identity_chains.py`.
- Uses: the precise "same node" test between two jobs (`a.same_node_as(b)` below), run
  summaries and observability that must tell two slots on one source apart, probes and
  restrictions attached per edge (an edge is pinned by the total identities of its two
  ends), and comparing a loaded job with a live one. Storage keeps the content hash.

## 3. Membership methods

`in`, `==` and `hash()` answer a vague question. Step 3 keeps `==` and `hash()` exactly as on
`main` and documents what each one compares. A small set of descriptive methods is proposed
so that callers say what they check. **Step 3 adds nothing public**: each method below is a
proposal for the developer to approve. The implementation uses private helpers with the same
meaning.

| Proposed method | Semantics | In step 3 |
|---|---|---|
| `graph.holds(node) -> bool` | True if and only if this graph recorded this object (`is`). Another graph's object is never held | Proposal only |
| `graph.node_for_label(label) -> Node` | The node this graph shows under the label; `KeyError` naming the known labels otherwise | Proposal only; `graph.nodes[label]` and `graph.<label>` already do this |
| `a.same_declaration_as(b) -> bool` | Equal node hashes: same structure and slot names, whatever is bound | Proposal only |
| `a.same_computation_as(b) -> bool` | Equal content hashes: same computation over the same data. Raises `UnboundSourceError` when either is undefined | Proposal only |
| `a.same_node_as(b) -> bool` | Equal total identities (section 2 (5)). Raises `UnboundSourceError` when undefined | Proposal only, with the total identity follow-up |

### 3.1 What `in`, `==` and `hash()` do in step 3

Run on `main` at `813c5110` (rows 43 to 51, section 6):

- `a == b` between nodes: `main` compares identity structures, so two job nodes are equal
  when their computations over their data are equal (their content hashes agree). Step 3
  keeps `main`'s answer in every row. The head today answers by node hash (`True` for two
  instances on different sources, row 43): the implementation restores `main`'s.
- `hash(node)`: `main` returns the content hash as an integer. Step 3 keeps it. No graph
  container uses a node's `__eq__` or `__hash__` (R2), so neither answer decides membership.
- DAG and vertex-list membership follow section 2 (4). The label mapping raises
  `UndefinedGraphMembershipError` for stream, node and invocation operands. Public
  vertex collection operations use main's node equality and hashing on demand.
- Adjacency results are `frozenset` snapshots, as on `main`. Building a public
  snapshot uses the public node hash. Internal traversal resolves adjacency by graph key.
- Execution observers receive `main`'s content digest in `on_node_start` and
  `on_node_end`, including after a rebind and when reading a saved run.
- `graph.nodes[label]`, `graph.<label>`: unchanged from `main`; always this graph's own node.
  The head today keys `job.nodes` by graph key (`job.nodes["output"]` raises `KeyError`): the
  implementation restores `main`'s label keys.

## 4. Terms

- **Graph**: a `Pipeline` (a blueprint) or a `PipelineJob`, while it records steps.
- **Capture**: recording a step into a graph, `pod(stream)` inside `with graph:`. Every
  input of the step is either a node this graph already holds or a new **leaf**.
- **Leaf**: an input the graph does not trace further back. It becomes a slot.
- **Leaf object**: the object a leaf stands for. For a root source, a source wrapper, a
  prebuilt stream or a raw stream, the object itself. For an explicit slot declared from a
  stream (`SourceNode.from_stream(s, name=...)`), the stream `s` it was declared from; the
  declaration remembers `s` for this comparison only (not bound, not hashed, not saved). For
  a slot declared from schemas alone, the declaration itself. For a job's slot, its bound
  source, or the slot itself when unbound.
- **Slot**: a named input of a graph. An **explicit slot** has a name the user gave
  (`SourceNode(name=...)`, `SourceNode.from_stream(s, name=...)`). An **implicit slot** gets
  its name from the leaf: a root source's `source_name`, or `<label>:<content digest>` for
  anything else (`slot_name_for` on `main`).
- **Graph key**: the string under which the graph keeps a node, its edges and its label. In
  step 3 it is `node_hash_v1:<hex>`, the node hash of the pipeline hash and the name chain,
  or a `legacy:` fallback where the node hash is undefined (custom operators).
- **Wire key**: the key a saved file writes for a node, its edges and operator inputs. In
  step 3 it is `main`'s key: the node's content hash (`semantic_v1:<hex>`).
- **Instance**: a job made from a blueprint, `PipelineJob.from_pipeline(blueprint, ...)`.
  Two instances of one blueprint have equal node hashes, since their slot names are equal.
- **Foreign object**: a node, slot or stream that another graph recorded, or a stream built
  over one.

## 5. The rules

Four rules generate the table in section 6.

**R1. The receiving graph names every leaf, at capture, before anything is compared.**
The name comes only from the leaf and from what the user passed: the explicit name if one
was given; the `source_name` of a root source or source wrapper; otherwise
`<label>:<content digest>`, with `main`'s content hash read once at capture (D43). A name,
key or label that another graph gave the object is never the leaf's name. Both a `Pipeline` and a `PipelineJob` refuse foreign
objects (Q1, rows 20–28, 52 and 55–59).

**R2. A slot name has exactly one leaf object, and in a job a source object has exactly one
slot.** (Q3b, Q4.) Two captures are the same node if and only if the receiving graph
computes the same graph key for them. For a leaf: the same slot name and the same leaf
object. A second, different leaf object under a name already taken is refused, whatever its
content or schema, until source equivalence is defined (ITL-1553). In a job, one source object
bound to two slots is refused, at capture and at bind, until step 6. Each refusal happens at
the step that brings the second leaf, or at the `bind` call, before anything is recorded or
bound. No graph container uses Python `__eq__` or `__hash__` of a node, stream or
invocation internally. Mixing an explicit declaration and a direct capture of its exact
leaf is refused in either order, including across compilations. Rows 53–54 cover the same
slot name and row 66 covers separate names. Separate explicit blueprint slots remain
declarations and can be bound to distinct objects (row 6).

Built-in and user-defined operators group upstream graph keys according to
`argument_symmetry`. Tuple groups preserve order, and frozenset groups allow
permutations of their members. This applies at every level of a nested group and
also when a node uses a legacy graph key (row 82).
An inherited commutative grouping cannot override an operator's own tuple
declaration. Ordered captures at different argument positions retain separate
execution identities and both branches' rows (row 83).

**Names share one namespace.** The receiving graph checks root names, explicit
and implicit slot names, and explicit, automatic and numbered step labels at
capture. Reusing the object that holds a name leaves the existing entry in place.
A different slot or step that would take the name is refused (row 72). Main's
suffix allocation still applies to step display labels, including duplicate
explicit labels (Q6b) and reserving slot names and explicit step labels before
publishing automatic suffixes. Row 39 keeps main's numbering when a step introduces its
own input slot with the same name as its explicit or automatic label. BL16 orders
same-named unlabelled steps by node hash. An independent stream and an in-graph
computation sharing a legacy execution identity are refused at capture and at bind
(row 67). Two slots cannot share a legacy execution identity, even when they have
different inferred names (row 74). Refusal requires a legacy execution key shared
by two distinct slot records or by a slot and a recorded step. A schema-only slot and
steps depending on it have no concrete execution identity. The stream used to declare
the slot supplies schemas and supports leaf-object comparison. A collision that depends
on bindings is decided using the proposed bindings and their downstream identities (row 75).
Capture stages only new slot records and the retained step against an index of published
execution roles. It publishes the index changes together with the graph (row 77).
A job validates the proposed execution roles when a live descriptor is rewired, when
bindings change, and when the graph is recompiled. A later capture uses those roles,
including a prebuilt slot's current digest under its original slot name (rows 67 and 74).
Capture also refreshes roles when a stored-result source follows a changed upstream job.

**R3. Keys are fixed at capture, and only this graph's keys are used.** A graph key published
by another graph (a compiled key, another job's node hash) is never used as this graph's
key, and an object this graph did not record is not one of its members. A key is not
recomputed after a bind, a rebind or a recompile. The wire key is `main`'s content hash read
at capture and kept. The saved file, the run URI and the run's stored rows are projected
from the graph exactly as `main` builds them: the same representative node for each wire
key, the same edge set, the same execution grouping, and `main`'s label choice (Q6).
Row 83 records main's erroneous commutative hashes for declared ordered
operators. Rebuilding those captures uses ordered hashes. Existing saved jobs
retain their recorded hashes and can still read their prior rows. Row 85
refuses capture from a held compiled blueprint step pending a decision on
main's saved blueprint projection. Row 87 refuses an input replacement that
would change a captured blueprint's wire identity. Recompilation checks the
held slot's declared schema before publishing the graph. A second call on the
same pod and input objects still refuses if their graph key changes.

**R4. What this document does not decide is refused.** Where `main` refuses, step 3 keeps
`main`'s error. The classifier resolves each input before deriving a name or computing a
key. The kinds are:

- This graph's own recorded invocation stream, compiled job node or slot. A step built
  inside the receiving graph links to it. An outside-built stream over it follows row 15.
  A later blueprint capture from its own compiled step is refused under row 85.
- A foreign node, slot or invocation stream. This includes standalone job slots,
  bound and unbound job objects, blueprint objects, and nodes and slots restored from
  either file format. The same refusal applies through a prebuilt stream or a live wrapper.
- A standalone blueprint slot declaration (from schemas or from a stream), a root source
  (including a cache or a stored-result source), or an independent raw or prebuilt stream.
  These are leaf candidates subject to the named-slot rules and the source checks.
  Reading stored results through `as_source()` ends the live graph walk.
- Any other input type is refused (row 60).

The same classifications apply to function, operator and side-effect registration, to
direct record calls and to calls routed through a tracker. An invocation graph exported
for reconstruction transfers declarations and mapped argument positions from that
export. An independently constructed graph or a replacement of an export
follows the normal capture boundary and cannot authorize foreign outputs or
declarations (row 84). The receiver creates its own slots and nodes.
The compiled function and operator setters use the same input classifier. A
replacement would change the published topology, so these setters refuse it
before changing the node. Reassigning the same objects in the same order is
allowed. Jobs keep the existing shadowed-step diagnostic for an in-graph
proposal that would share another step's execution identity. Source overrides
go through slot binding. A standalone descriptor can still be edited subject
to its receivers' validation.

The standalone DAG and NetworkX adapter use the caller's objects as keys.
Blueprint slot declarations preserve main's reserved-column refusal, including
when a bound source proxy supplies a schema containing system tags.

An in-graph filter and capture from a live node after
a run are instances of rows 1 and 2. A loaded graph is read-only for capture (61–62).
An exported blueprint projected from a job is also read-only for capture (70).
A slot declaration belongs to its receiver as soon as capture succeeds, even
before compile (71). A tracker call that reaches several receivers validates
their captures and declaration ownership before publishing to any of them. The
live-input provenance check also applies when a job
prepares a binding through instantiation, `bind` or its slot setter (69).
An executable node constructed independently of any graph is a prebuilt
stream and can still be bound as such (73). A standalone operator descriptor
can supply the schema of an implicit blueprint slot, to be bound to a
compatible concrete stream when the blueprint is instantiated (row 86).

### 5.1 Refusal errors

Every new refusal raises `InconsistentSourceError` before anything is recorded or bound:

| Kind | Rows | Error text |
|---|---|---|
| Foreign object | 20–28, 52, 55–59 | `Capturing source slot 'slot' from outside this pipeline is not supported yet (ITL-1559). Pass the source itself, or use node.as_source() to read another job's stored results.` (use "job" for a job receiver, as on `main`. For a node, use the slot reached below it when available.) |
| Second leaf object under a taken slot name | 12, 19, 35, 37, 38 | `Slot 'x' already holds <first leaf>; <second leaf> is another object under the same name. A slot holds exactly one source object until source equivalence is defined (ITL-1553). Pass the same object again, or declare the second one under its own slot name with SourceNode.from_stream(stream, name=...).` |
| One source object on two slots in a job, or mixed explicit and implicit names in a blueprint | 6, 7, 66 | `Source 'dict_v1:a' would be read by slots 'x' and 'y'. One source object on two slots is not supported yet (ITL-1559, step 6). Read it through one slot and branch from that slot.` |
| Step and slot name clash, or taking an allocated numbered label | 72 | `Name 'x' already holds <first object>; <second object> is another object under the same name. Use the original object or choose a distinct name (ITL-1559).` |
| A slot and a step share a legacy execution identity at capture or bind | 67 | `Slot 'x' and an in-graph step share a legacy execution identity. Capture the step inside the graph and reuse its output (ITL-1559).` |
| Two slots share a legacy execution identity at capture or bind | 67, 74 | `Slots 'x' and 'y' share a legacy execution identity. Bind distinct sources to the slots, or read through one slot and branch from it (ITL-1559).` |
| A declaration and a direct capture read the exact same source under one name | 53–54 | `The same source object is already declared under slot 'x'. Use the slot declaration or capture the source directly (ITL-1559).` |
| Later capture from a compiled blueprint step | 85 | `Capturing compiled blueprint step 'first' is not supported yet (ITL-1559). Pass the original invocation stream to add a downstream step.` |
| Rewire a descriptor used by a captured blueprint | 87 | `Cannot rewire 'external' because a captured blueprint uses its input identities (ITL-1559). Create a new descriptor for the rewired inputs.` |
| Recompile a held slot after its schema changes | 87 | `Cannot recompile source slot 'slot' because its captured schema changed (ITL-1559). Restore the original schema or capture the new schema in a new blueprint.` |
| Same pod and input objects resolve to a different graph key | 87 | `Capturing the same pod and input objects under a different graph key is not supported yet (ITL-1559). Create a new descriptor for the rewired inputs.` |

The unknown-input error is `Capturing an input of type '<type>' is not supported yet
(ITL-1559). Pass a source or a supported stream.` The loaded graph error is `Capturing into
a loaded <pipeline or job> is not supported yet (ITL-1559). Rebuild the <pipeline or job>
from its original code before adding steps.`

A leaf is shown as its kind and its name: `source 'dict_v1:a'`, `prebuilt stream
'double:61a…'`, `declared slot 'x'`. Main's own refusals (rows 8, 9, 15, 16, 20, 30, 31, 33,
36) keep `main`'s type and text.

## 6. The table

Notation for the snippets: `s = DictSource([...], source_id="a", tag_columns=["id"],
tag_only_columns=True)`; `D`, `T`, `P` are function pods; `J = PipelineJob("j",
database=db)`; `B = Pipeline("p")`; `tpl` is a blueprint with slot `slot` feeding step
`output`; `inst(s) = PipelineJob.from_pipeline(tpl, sources={"slot": s})`, and `inst()` the
unbound instance. "Leaf key" means `node_hash_v1(pipeline hash, ("slot", name))`.

Rows 1 to 42: "Main today" was run on `origin/main` at `2b4d30dc` through the public API
(one script per case, outside the repository); "Head today" is PR 662 at `e06ae8f2`. Rows 43
to 51 were run on `origin/main` at `813c5110` and on PR 662 at `7e393d02`. Section 8 lists
each snippet with its raw result. In the "Decision" column, **Refuse (change)** marks a row
`main` accepts.

| # | What enters the graph | Main today (run) | Head today | Slot name (R1) | Same node when (R2) | Saved (R3) | Decision |
|---|---|---|---|---|---|---|---|
| 1 | A pod applied to a stream built inside this graph | 3 nodes, rows correct | = main | The root's `source_name` | Same pod and same input keys | = main | Accept |
| 2 | A node of this job, used in a later capture | 3 nodes, rows correct | = main | No new leaf | The held node's key | = main | Accept |
| 3 | A root source object, once | Slot `a`, rows correct | = main | `source_name` (`a`) | One leaf | = main | Accept |
| 4 | One source object, same pod twice, labels `d1`, `d2` | One node, label `d1` | One node, label `d2` | `a` | Equal keys: one node | = main | Accept, one node, label `d1` (Q6) |
| 5 | One source object, two pods | 3 nodes | = main | `a`, one slot | The two steps differ by pod | = main | Accept |
| 6 | One source object bound to two declared slots (`bind`) | Accepted. 4 nodes; `rb` reads zero rows after the run (ITL-1442) | = main | `a` and `b`, as declared | One object on two slots | Nothing | **Refuse (change)** at `bind` (Q4); step 6 |
| 7 | One source object on two explicit slots at capture | Accepted. 4 nodes; `ry` reads zero rows | = main | `x` and `y` | One object on two slots | Nothing | **Refuse (change)** at the step that brings `y` (Q4); step 6 |
| 8 | Two source objects with equal content hash (also: one `source_id`, other rows) | Refused, `InconsistentSourceError` (PR 577) | = main | `a` for both | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 9 | Two sources with one `source_name` and other key columns, job or blueprint | Refused, `InconsistentSourceError` (ITL-1506) | = main | `a` for both | Would be one slot | Nothing | Refuse, `main`'s error |
| 10 | A prebuilt stream (built outside any graph), once | Implicit slot `double:<digest>` | = main | `<label>:<content digest>` (D43) | One leaf | = main | Accept |
| 11 | The same prebuilt stream object, twice | One slot, one step node | = main, label `p2` | `double:<digest>` | One leaf object: one node | = main | Accept, label `p1` (Q6) |
| 12 | Two prebuilt streams, equal pipeline hash, equal content | One slot, one step node | = main, label `p2` | One name (equal digest) | Two leaf objects under one name | Nothing | **Refuse (change)** (Q3b); ITL-1553 |
| 13 | Two prebuilt streams, equal pipeline hash, other content | Two slots, rows correct | = main | Two names (digests differ) | Different names | = main | Accept |
| 14 | A prebuilt stream over a root also captured directly | Two slots (`a`, `double:<digest>`) | = main | `a`; `double:<digest>` | Different names | = main | Accept |
| 15 | A prebuilt stream over this job's own slot | Refused, `InconsistentSourceError` (ITL-1559 stopgap) | = main | None | - | Nothing | Refuse, `main`'s error |
| 16 | A raw `ArrowTableStream` without system tags, in a job | Refused at bind, `SourceSpecMismatchError` | = main | `ArrowTableStream:<digest>` | - | Nothing | Refuse, `main`'s error |
| 17 | A raw `ArrowTableStream` with system tags, once | Implicit slot, rows correct | = main | `ArrowTableStream:<digest>` | One leaf | = main | Accept |
| 18 | Two raw streams, other content (job or blueprint) | Two slots, rows 6 and 8 | = main (fixed after the third review) | Two names | Different names | = main | Accept |
| 19 | Two raw stream objects, equal content | One slot | = main | One name | Two leaf objects under one name | Nothing | **Refuse (change)** (Q3b); ITL-1553 |
| 20 | A node or slot of another job, captured into a `PipelineJob` (bound or unbound) | Refused, `InconsistentSourceError` (ITL-1559 stopgap) | = main | None | - | Nothing | Refuse, `main`'s error |
| 21 | A bound node of another job, captured into a blueprint | Implicit slot `output:<digest>` | = main | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 22 | An unbound node of another job, into a blueprint | Implicit slot `output:<schema digest>` | = main | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 23 | Nodes of two instances, same binding, into one blueprint | One slot, one step node | = main, label `p2` | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 24 | Nodes of two instances, different bindings, into one blueprint | Two slots, two steps | **Two nodes: one input lost, no error** | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 25 | A bound slot of another job, into a blueprint | Implicit slot `slot:<digest>` | = main | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 26 | An unbound slot of another job, into a blueprint | Implicit slot `slot:<schema digest>` | = main | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 27 | Slots of two instances, different bindings, into one blueprint (fourth review) | Two slots; rows `[6, 8]` and `[16, 18]` | **Two nodes; `from_second` runs on the first source, `[6, 8]`, no error** | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 28 | A loaded job's node, into a blueprint | Implicit slot `output:<digest>`; same bytes as row 21 | = main | None (foreign) | - | Nothing | **Refuse (change)** (Q1); ITL-1700 |
| 29 | `node.as_source()` of another job's node | Slot named by the derived source name | = main | `source_name` (`semantic_v1:<hex>`) | One leaf | = main | Accept |
| 30 | Two `as_source()` objects of one node | Refused, `InconsistentSourceError` (PR 577) | = main | One name | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 31 | `as_source()` of a loaded job's node, into a job | Refused, `SourceSpecMismatchError` (pre-existing) | = main | - | - | Nothing | Refuse, `main`'s error; out of scope |
| 32 | A `CachedSource` | Slot named by the wrapped source | = main | Wrapped `source_name` | One leaf | = main | Accept |
| 33 | A `CachedSource` and its wrapped source together | Refused, `InconsistentSourceError` (PR 577) | = main | One name | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 34 | An explicit slot name repeated, same leaf object | One slot | = main | `x` | One leaf object: one slot | = main | Accept |
| 35 | An explicit slot name repeated, other leaf object, same schema (blueprint) | One slot | = main | `x` | Two leaf objects under one name | Nothing | **Refuse (change)** (Q3b); ITL-1553 |
| 36 | An explicit slot name repeated, other schema | Refused, `InconsistentSourceError` | = main | `x` | Would be one slot | Nothing | Refuse, `main`'s error |
| 37 | An explicit slot and a root source with the same name, blueprint | **Inconsistent**: 3 graph nodes, 4 saved nodes, two slots named `x` | One slot `x`, 3 saved nodes | `x` for both | Two leaf objects under one name | Nothing | **Refuse (change)** at the step that brings the root (Q3) |
| 38 | An explicit unbound slot and a bound root source with the same name, job | **Inconsistent**: two slots named `x`, 4 graph nodes, 3 saved | **One unbound slot; `t` reads zero rows, no error** | `x` for both | Two leaf objects under one name | Nothing | **Refuse (change)** at the step that brings the root (Q3) |
| 39 | A step introduces a slot with the same name as its explicit or automatic label | Main numbers the slot alone for an explicit step label and both labels for an automatic step label | Automatic case was refused | Slot binding name | Own input | = main | Accept and preserve main’s numbering |
| 40 | One input twice in an ordered operator, `MergeJoin()(s, s)` | One slot, one edge; both argument positions run (#667) | = main, positions `(0, 1)` | `a` | One leaf, two positions | = main | Accept |
| 41 | One step declared `r1`, then `r2`, then unlabelled | One node, label `r1` | One node, label `r2` | `a` | Equal keys: one node | = main | Accept, label `r1` (Q6) |
| 42 | A foreign object looked up in a graph (`j2.output in j1.dag`, adjacency) | `False`; adjacency raises `KeyError` | `True`; adjacency answers | - | Not a member (R3) | - | **Refused (developer, 2026-11-29)**. Foreign adjacency raises `KeyError`. |
| 43 | Two instances of one blueprint on DIFFERENT sources: `==`, `hash`, `in`, label, adjacency | `==` False; hashes differ; `in` False; `j1.nodes["output"]` is `j1`'s; adjacency `KeyError` | `==` True; hashes equal; `in` True; adjacency answers; `j1.nodes["output"]` raises `KeyError` | - | Not a member | - | **Refused (developer, 2026-11-29)**. Different nodes compare unequal and have distinct hashes. Label access and foreign adjacency follow row 42. |
| 44 | Two instances on the SAME source object | `==` True; hashes equal; `in` False (also for `j1`'s own node); adjacency `KeyError` | `==` True; `in` True; adjacency answers | - | Not a member | - | **Refused (developer, 2026-11-29)**. Equal nodes retain equal hashes. Own adjacency answers and foreign adjacency raises `KeyError`. |
| 45 | Two instances on two equal source objects | As row 44 | As row 44 | - | Not a member | - | **Refused (developer, 2026-11-29)**. Equality, hashing and adjacency follow row 44. |
| 46 | Two UNBOUND instances | `==` True; hashes equal; `j2.output in j1.dag` **True**; adjacency answers | = main | - | Not a member | - | **Refused (developer, 2026-11-29)**. Unbound nodes compare equally. Foreign adjacency raises `KeyError`. |
| 47 | A bound and an unbound instance | `==` False; `in` False; adjacency `KeyError` | `==` True; `in` True | - | Not a member | - | **Refused (developer, 2026-11-29)**. Bound and unbound nodes compare unequally. Foreign adjacency raises `KeyError`. |
| 48 | A job's OWN node, job made by `from_pipeline(..., sources=...)` | `j.output in j.dag` **False**; adjacency of `j.output` raises `KeyError`; `j.nodes["output"] is j.output` | `in` True; adjacency answers; `j.nodes["output"]` raises `KeyError` | - | A member | - | **Accept** own-node membership and adjacency, including after instantiation binds the source. |
| 49 | A job's own node, job built by capture | `J.d in J.dag` True; `J.nodes["d"] is J.d` | `J.nodes["d"]` raises `KeyError` | - | A member | - | **Accept** the directly captured node in membership and adjacency queries. |
| 50 | A job's own node, unbound instance then `bind` | `in` True before and after the bind | = main | - | A member | - | **Accept** own-node membership and adjacency before and after binding. |
| 51 | A blueprint's own node, and an instance's node, in the blueprint's `dag` | `tpl.output in tpl.dag` True; `inst().output in tpl.dag` **True** | = main | - | Own: member; instance's: not | - | **Accept** the blueprint’s own node in membership and adjacency queries. **Refuse** the instance’s node as in row 42. |
| 52 | A standalone `SourceJobNode` (built by `SourceJobNode.from_stream`, in no job) captured into a `Pipeline` | Accepted at capture (checked only against other leaves) | = main | None (foreign) | - | Nothing | **Refuse (change)** as row 21 (section 10); ITL-1700 |
| 53 | Explicit slot from `s` named `a`, then the exact `s` captured implicitly | Declared branch empty with a partial run | Both branches run and storage changes | `a` | One object through two capture routes | Nothing | **Refuse (developer, 2026-11-29)** the second capture, including across compilations. ITL-1553 tracks accepting both routes with one slot. |
| 54 | Row 53 in reverse order | Same partial run | Same storage change | `a` | One object through two capture routes | Nothing | **Refuse (developer, 2026-11-29)** the second capture. ITL-1553 tracks accepting both routes with one slot. |
| 55 | Compiled node from another blueprint, captured into a blueprint or a job | Capture succeeds | Capture succeeds | None (foreign) | — | Nothing | **Refuse (change)** |
| 56 | Compiled slot from another blueprint, captured into a blueprint or a job | Capture succeeds | Capture succeeds | None (foreign) | — | Nothing | **Refuse (change)** |
| 57 | The invocation stream returned during another blueprint's capture | Capture succeeds | Capture succeeds | None (foreign) | — | Nothing | **Refuse (change)** |
| 58 | Outside-built projection over another blueprint's node | Capture succeeds | Capture succeeds | None (foreign) | — | Nothing | **Refuse (change)** |
| 59 | A loaded blueprint's node, slot or prebuilt projection over its node | Capture has no deliberate foreign-object refusal | Same | None (foreign) | — | Nothing | **Refuse (change)** |
| 60 | An object of unknown kind through a direct record method | No capture diagnostic | No capture diagnostic | None | — | Nothing | **Refuse** with the type and remedy |
| 61 | Add a step to a loaded blueprint | No working extension route | Graph-key lookup fails | None | — | Nothing | **Refuse** at capture |
| 62 | Add a step to a loaded job | Loaded jobs cannot compute | Loaded jobs cannot compute | None | — | Nothing | **Refuse** at capture |
| 63 | Side-effect pod captured over a root source | Delivers both rows | Delivers both rows | Root's `source_name` | Same input and pod use one node | = main | Accept as row 1 |
| 64 | Stored-result source with `tags_as_data` and a custom source ID | Promoted tag is data downstream | Same | Wrapper's `source_name` | Same wrapped source object | = main | Accept as row 29 |
| 65 | Two distinct job steps sharing an explicit label | Both run with labels `d_1` and `d_2` | Context exit raises | Each root's `source_name` | Distinct steps | = main | Accept; assign suffixes by main's content-hash order |
| 66 | Explicit declaration from a leaf with a different name from that leaf's implicit name, in either order | Separate slots | Separate blueprint slots; job refuses | Two names for one object | — | Nothing | **Refuse** with the row 7 diagnostic |
| 67 | A prebuilt slot shares a legacy execution identity with an in-graph step, at capture or after binding | Prospective collision can fail in sync or succeed with empty rows in async | Late binding succeeds with empty rows | Receiving slot name | Distinct roles, same execution identity | Nothing | **Refuse** capture, instantiation, bind and setter before mutation |
| 68 | Implicit source capture matches one of two existing explicit names for the same leaf | Capture succeeds | Capture succeeds | Both explicit names already held | Same source, mixed names | Nothing | **Refuse** the implicit capture with the row 7 diagnostic |
| 69 | Bind another graph's live invocation stream, compiled node or prebuilt wrapper | Accepts some forms and refuses live job-slot dependencies | Same | Receiving slot | Foreign | Nothing | **Refuse** through instantiation, bind and setter. Keep main's error when it already refuses |
| 70 | Add a step to a job-derived blueprint, using an independent root or the blueprint's own slot | Compile can discard the original branch | The original branch can be discarded or capture raises a graph-key error | — | — | Existing blueprint | **Refuse** at capture and keep the compiled blueprint |
| 71 | Capture the same declaration in multiple receivers, in sequence or in one tracker call | Accepts stacked capture | Stacked call refuses after publication to one receiver | Declaration’s slot name | One owner | Nothing | **Refuse** the second use and publish nothing to any receiver for a refused tracker call |
| 72 | An unrelated slot and step claim one name, or a new object claims a numbered label | Labels can be renumbered | Labels can be renumbered | Taken name | Distinct objects | Nothing | **Refuse** the second claim, with the row 39 and 65 numbering behavior |
| 73 | Bind a standalone executable node over an independent stream | Function bindings keep metadata and load-only runs refuse side-effect delivery | Same | Receiving slot | Independent prebuilt stream | = main | Accept the binding and keep the existing run rules |
| 74 | Capture equal-content prebuilt streams with different inferred names and branch from both | One legacy input and computation; the downstream output is `[70, 90]` in sync and async | The legacy projection can leave the downstream output empty | `first:<digest>` and `second:<digest>` | Two slots share one legacy execution identity | Nothing from the refused capture | **Refuse** the second capture, name both slots and preserve the first branch |
| 75 | Capture a declaration made from a stream with the same digest as a recorded step. Also try a declaration made from schemas alone. Instantiate the blueprint unbound and supply distinct bindings. | Both branches run with outputs `[7, 9]` and `[17, 19]` | Same | Explicit `declared`, implicit `left` | Independent slots after bind | Main's wire keys | **Accept** either capture order and bind route |
| 76 | Inspect `Pipeline.graph` or `PipelineJob.graph` | Legacy vertices, edges and attributes | Read-only view | — | — | As on main | **Removed (developer, 2026-11-29)**. Use `dag`, `nodes[label]` and `diagram()`. |
| 77 | Capture independent branches in one graph | Legacy capture checks | Each new slot and retained step visits the execution-role index once | Distinct | Distinct | As on main | **Check incrementally** |
| 78 | Edit vertices, edges or attributes through `Pipeline.graph` or `PipelineJob.graph` | Edits change the public graph | Read-only view | — | — | As on main | **Removed (developer, 2026-11-29)**. Use the pipeline API to change a pipeline. |
| 79 | Bind a source and a database that cannot store a pending step’s table | Before compile, the pending source name is refused | The incompatible database is refused before either binding is published | Pending source name | Prospective nodes, including any compiled branches | Nothing | **Validate before publication**. Keep sources, databases, execution context and capture registries intact. |
| 80 | Use a compiled blueprint or directly captured job DAG as a vertex collection | Iteration, sizing, reversal, comparison, set algebra, disjointness and membership of held vertices work | Some operations raise through their own membership guard | — | Held vertices | = main | **Preserve** main’s collection results and own-vertex queries, including NetworkX membership checks. |
| 81 | Insert a foreign compiled node or invocation stream through the public DAG, as a vertex or either edge endpoint | Insertion succeeds silently and the invocation stream can subsequently be captured as an implicit source | Insertion succeeds and later capture can raise a bare `KeyError` | — | Foreign | Nothing | **Refuse** topology edits through the public DAG before mutation. Direct capture gives the existing foreign-source diagnostic. |
| 82 | Capture a user-defined commutative join on `(a, b)` as `first` and on `(b, a)` as `second`. Capture `adjusted` over the second call. | One join, two downstream rows | Before the fix, two join vertices and no visible downstream rows despite two successful computations | `a`, `b` | Declared symmetry groups both calls under `first` | Main's bytes | **Accept** both calls using one graph vertex. Apply the declared argument grouping to built-in and user-defined operators. |
| 83 | Capture a custom operator declaring a tuple and selecting its first argument, then reverse the arguments. | Silently keeps only the first branch. | Both branches run. | `a`, `b` | Same tuple of upstream keys | Rebuilt jobs write ordered hashes. Each revision reads the other's saved job and rows. | **Accept** both ordered branches. |
| 84 | Reconstruct a two-step invocation graph with a foreign node substituted for the first output and used as the second input. | Invocation graphs carry no positional outputs. | Refuses the foreign object with the direct-capture diagnostic. | None (foreign) | — | Nothing | **Refuse** the substitution. An intact export reconstructs normally. |
| 85 | In a later blueprint capture, feed a held compiled step into a new step. | Adds an implicit slot and the new step exposes no rows when only the original source is bound. | Refuses the capture. The original invocation stream works. | None | Held compiled blueprint step | Nothing from the refused capture | **Refuse** pending the developer's decision in §10. Use the original invocation stream. |
| 86 | Capture a downstream step from a standalone operator descriptor in a blueprint. | Accepts it as an implicit input and runs with a compatible concrete binding. | = main | `<label>:<content digest>` | One leaf | = main | **Accept** the independent schema descriptor. |
| 87 | Capture a projection over a standalone descriptor and replace the descriptor's inputs, or recompile after the input schema changes independently. | Can misroute downstream captures or fail to instantiate the resulting blueprint. | Refuses the rewire or recompilation. Earlier and later uses of the first output read the first slot with the original wire keys. | Original slot only | Replacement inputs can change a wire key even when the schema is identical | No change from the refused operation | **Refuse** the operation. Reassigning the same objects in the same positions is a no-op. Create a new descriptor for different inputs. |

Section 7.2 records the public membership decision and adjacency results.

## 7. Behaviour changes against `main` in step 3

### 7.1 Routes `main` accepts and step 3 refuses

| Rows | Route | Remedy | Turned on again by |
|---|---|---|---|
| 6, 7 | One source object on two slots of a job | Read the source through one slot and branch from that slot | Step 6 of ITL-1559 (both branches run; ITL-1442) |
| 21 to 28, 52 | A node or slot of another job (instance, unbound or loaded), or a standalone job slot, captured into a `Pipeline` | Pass the source itself, or `node.as_source()` for another job's stored results | ITL-1700 (consistent slot naming) |
| 12, 19, 35 | A second leaf object under a slot name already taken (equal prebuilt streams, equal raw streams, a repeated explicit name) | Pass the same object again, or declare the second under its own slot name | ITL-1553 (source equivalence) |
| 37, 38 | An explicit slot and a root source taking the same name | Give the explicit slot another name, or pass the root source itself | None planned |
| 55–59 | A node, slot, invocation result or prebuilt projection from another blueprint, including a loaded blueprint | Pass the source itself, or read stored job output through `node.as_source()` | ITL-1700 |
| 60–62 | Unknown input type or capture into a loaded graph | Pass a supported stream, or rebuild the receiving graph from live code | — |
| 53–54 | One source object captured both directly and under its declaration | Choose one capture form and branch from it | Developer decision in section 10 |
| 66, 68 | Mixed explicit and implicit names for the same object | Read the source through one slot and branch from it | Step 6 of ITL-1559 |
| 67, 74 | Binding or capture would give two slots, or a slot and a step, one legacy execution identity | Use distinct bindings, or capture the step inside the graph and reuse its output | Step 6 of ITL-1559 |
| 69 | Binding another graph’s live output | Pass the source itself or use `node.as_source()` for stored results | — |
| 70–72 | Additive capture into a job-derived blueprint, reuse of a foreign declaration, or taking a held name | Rebuild from live code, create a declaration for each receiver, or choose a distinct name | — |
| 85 | Late capture using a compiled blueprint step | Pass the original invocation stream | Developer decision in section 10 |
| 87 | Rewire a descriptor used by a captured blueprint or recompile a held slot with a changed schema | Create a new descriptor for different inputs. Restore the original schema or build a new blueprint for the changed schema. | — |

Tests and documentation samples on `main` that use one of these routes, found by running
`main` at `813c5110` with a probe that records each refused route (every test file that
builds a pipeline, and `tests/test_docs/test_doc_samples.py`). Each must change in the
implementation PR:

| Test on `main` | Route (rows) | What changes |
|---|---|---|
| `tests/test_hashing/test_identity_chains.py`, fixture `collapsed_nested_pair` (used by `test_combined_hashes_refuse_collapsed_commutative_groups` and the strict xfail `test_nested_symmetry_preserves_order_in_collapsed_pairs`) | One source object on slots `a` to `d` of a job, at capture and at `bind` (6, 7) | Build the four slots from four source objects of distinct content |
| `tests/test_hashing/test_identity_chains.py::test_slots_keep_their_names_across_bindings` | `job.bind(sources={"y_slot": source})` while `x_slot` holds `source` (6) | Bind `y_slot` to a second source with other rows; the blueprint part (one stream declared under two names) stays |
| `tests/test_pipeline/test_source_id_conflicts.py::test_bind_checks_all_prospective_slots_atomically` | `job.bind(sources={"right": second})` while `left` holds `second` (6) | Assert the new refusal there |
| `tests/test_pipeline/test_source_object_registration.py::test_bind_refuses_two_objects_with_one_hash` | `job.bind(sources={"a": first, "b": first})` (6) | Assert the new refusal |
| `tests/test_pipeline/test_source_object_registration.py::test_load_reuses_one_object_for_identical_saved_configs` | `job.bind(sources=dict.fromkeys(slots, source))`; the load then reuses one object for two slots (6) | The bind is refused; the load of such a file is refused too (section 10) |
| `tests/test_pipeline/test_source_object_registration.py::test_itl_1554_loading_shared_slots_feeding_the_same_pod` | `job.bind(sources={"a": source, "b": source})` (6) | The bind is refused; the ITL-1554 load failure it records needs another setup or moves to step 6 |
| `tests/test_pipeline/test_source_object_registration.py::test_swapping_or_rotating_slots_blocks_capture_but_preserves_rows` (setter variant) | Rotating bindings one `bound_source` setter at a time passes through one object on two slots (6) | The setter variant is refused mid-rotation; the one-call `bind` variant stays (the check reads the state after the whole call) |
| `tests/test_pipeline/test_source_object_registration.py::test_coalesced_captures_release_duplicate_projections` | Eight `source.select_data_columns(...)` objects of equal content captured into one blueprint (12) | Capture one projection object eight times, or assert the refusal |
| `tests/test_pipeline/test_source_object_registration.py::test_compile_refuses_schema_conflict_introduced_through_live_slot` | A standalone `SourceJobNode` captured into a `Pipeline` (52) | Refused at capture; the compile-time check needs another route or is unreachable from a blueprint |
| `tests/test_hashing/test_logical_type_forms.py::TestNestedIdentifier::test_a_saved_slot_loads_and_binds` | Loaded blueprint slot captured directly into a job (59) | Instantiate the operator-only blueprint with the source binding. |
| `tests/test_pipeline/test_source_object_registration.py::test_schema_declaration_gives_each_job_its_own_binding` | Compiled blueprint slot captured directly into a job (56) | Use a standalone declaration with the same name and schemas. |
| `tests/test_pipeline/test_source_object_registration.py::test_capture_reports_both_uses_of_slots_with_the_same_name` | A standalone `SourceJobNode` captured into a `Pipeline` (52) | The first capture is refused with the foreign-object error; the message test moves to two root sources or two blueprint slots |

No documentation sample uses a refused route (each page's samples were run with the probe).
Two pages describe source registration in prose and need a line each in the implementation
PR: `docs/concepts/sources.md` (the table of refused source combinations and their remedies)
and `docs/concepts/identity.md` ("A pipeline or job registers one source object per content
hash"): one object per slot name, and in a job one slot per source object.

Tests on `main` that hit a refused route but expect `main`'s own refusal there (rows 8, 9,
30, 36) keep passing only if `main`'s error is raised first: the implementation runs `main`'s
checks before the new ones. They are
`tests/test_core/sources/test_source_id_review_findings.py::TestFinding2SourcesSharingASlotName::test_two_sources_with_one_name_are_refused`,
`tests/test_core/sources/test_source_id_review_findings.py::TestSecondReview3Claims::test_one_name_with_two_schemas_names_both_full_ids`,
`tests/test_pipeline/test_source_id_conflicts.py::test_same_name_across_kinds_still_collides_at_capture_but_can_bind_separate_slots`
and
`tests/test_pipeline/test_source_id_conflicts.py::test_same_slot_name_describes_distinct_derived_sources_with_equal_rows`.

Method: every test file that builds a `Pipeline` or a `PipelineJob` (each file naming
`Pipeline(`, `PipelineJob`, `from_pipeline` or `SourceNode`, PostgreSQL and SpiralDB
integration files excepted) ran in one process on `main` at `813c5110` with a probe that
recorded each capture or `bind` taking a refused route; then `tests/test_docs/test_doc_samples.py`
ran with the probe in every page's interpreter. 28,980 tests passed; the one failure,
`test_coalesced_captures_release_duplicate_projections`, was the probe's own (it holds the
objects that test expects to be released). The probe is not committed.

### 7.2 Public answers that change

`==`, `hash()` and label access keep main's behavior. The developer's November 29, 2026
membership decision applies as specified in section 2 (4). Rows 42–51 distinguish held
vertices from foreign objects. A foreign node's adjacency raises `KeyError`.

On main at `39be606a`, two bound jobs instantiated from one blueprint answered `False`
for `j2.output in j1.dag` and raised `KeyError` for predecessors and successors of
`j2.output`. These results held with one shared source, separate sources with equal
content hashes, and sources with different hashes. Two unbound instances answered
`True`, with one predecessor and no successors for the foreign output. Main's bound
answers come from the stale hash-key issue described in row 48.

## 8. Snippets and raw results on `main`

Each line is the case body; the result is what `origin/main` printed (rows 1 to 42 at
`2b4d30dc`, rows 43 to 51 at `813c5110`). In rows 43 to 51, `src(name, base)` is a
`DictSource` with rows `base` and `base + 1`, and `tpl` is `with tpl: D.pod(src("slot", 0),
label="output")`.

| # | Snippet | Main result |
|---|---|---|
| 1 | `with J: d = D.pod(s, label="d"); P.pod(d, label="p")` | 3 nodes, 2 edges; `d=[6,8]`, `p=[7,9]` |
| 2 | `with J: D.pod(s, label="d")`, then `with J: P.pod(J.d, label="p")` | 3 nodes; `p=[7,9]` |
| 3 | `with J: D.pod(s, label="d")` | slot `a`; `d=[6,8]` |
| 4 | `with J: D.pod(s, label="d1"); D.pod(s, label="d2")` | 2 nodes, label `d1` |
| 5 | `with J: D.pod(s, label="d"); T.pod(s, label="t")` | 3 nodes; `d=[6,8]`, `t=[9,12]` |
| 6 | `with J: D.pod(a, label="ra"); D.pod(b, label="rb")`; `J.bind(sources={"a": s, "b": s})` | 4 nodes; `ra=[6,8]`, `rb=[]` |
| 7 | `with J: D.pod(SourceNode.from_stream(s, name="x")); D.pod(SourceNode.from_stream(s, name="y"))`; bind both to `s` | 4 nodes; `rx=[6,8]`, `ry=[]` |
| 8 | `with J: D.pod(src("a", 3)); T.pod(src("a", 3))` (also with other rows) | `InconsistentSourceError` |
| 9 | as 8, the second source with `record_id_columns=["id"]`, in `J` and in `B` | `InconsistentSourceError` (key columns) |
| 10 | `p = D.pod(s)`; `with J: P.pod(p)` | slot `double:61a…`; `p=[7,9]` |
| 11 | `p = D.pod(s)`; `with J: P.pod(p, label="p1"); P.pod(p, label="p2")` | 2 nodes, label `p1` |
| 12 | `p1, p2 = D.pod(s), D.pod(s)`; `with J: P.pod(p1); P.pod(p2)` | 2 nodes, label `p1` |
| 13 | `p1, p2 = D.pod(src("a", 3)), D.pod(src("b", 8))`; `with J: P.pod(p1); P.pod(p2)` | 4 nodes; `p1=[7,9]`, `p2=[17,19]` |
| 14 | `p = D.pod(s)`; `with J: T.pod(s); P.pod(p)` | slots `a`, `double:61a…`; 4 nodes |
| 15 | `pre = T.pod(J.a)`; `with J: P.pod(pre)` | `InconsistentSourceError` (prebuilt stream over slot `a`) |
| 16 | `with J: D.pod(ArrowTableStream(table, tag_columns=["id"]))` | `SourceSpecMismatchError` (system-tag columns) |
| 17 | `r = ArrowTableStream(s.as_table(columns={"system_tags": True}), tag_columns=["id"])`; `with J: D.pod(r)` | 2 nodes; `d=[6,8]` |
| 18 | two one-row slices of 17; `with J: D.pod(r1, label="d1"); D.pod(r2, label="d2")`; also in `B` without system tags | 4 nodes; `d1=[6]`, `d2=[8]` |
| 19 | the same slice twice as two objects; `D.pod(r1)`; `T.pod(r2)` | 3 nodes, one slot |
| 20 | `j1 = inst(s)`; `with PipelineJob("outer", ...): P.pod(j1.output)` (also `j1.slot`, also unbound) | `InconsistentSourceError` (slot from outside this job) |
| 21 | `j1 = inst(s)`; `with B: P.pod(j1.output)` | slot `output:61a…`, 2 nodes |
| 22 | `j1 = PipelineJob.from_pipeline(tpl)`; `with B: P.pod(j1.output)` | slot `output:285…`, 2 nodes |
| 23 | `j1, j2 = inst(s), inst(s)`; `with B: P.pod(j1.output); P.pod(j2.output)` | 2 nodes, label `p1` |
| 24 | `j1, j2 = inst(src("a", 3)), inst(src("b", 8))`; `with B: P.pod(j1.output); P.pod(j2.output)` | 4 nodes; slots `output:61a…`, `output:685…` |
| 25 | `j1 = inst(s)`; `with B: T.pod(j1.slot)` | slot `slot:d6645…`, 2 nodes |
| 26 | `j1 = PipelineJob.from_pipeline(tpl)`; `with B: T.pod(j1.slot)` | slot `slot:c24c9…`, 2 nodes |
| 27 | `j1, j2 = inst(src("a", 3)), inst(src("b", 8))`; `with B: D.pod(j1.slot); D.pod(j2.slot)`; job from `B` bound by slot name | 4 nodes; `from_first=[6,8]`, `from_second=[16,18]` |
| 28 | `j1 = inst(s)`; run, save, `loaded = PipelineJob.load(...)`; `with B: P.pod(loaded.output)` | slot `output:61a…`; saved bytes equal row 21's |
| 29 | `j1 = inst(s)`; run; `with J: P.pod(j1.output.as_source())` | slot `semantic_v1:61a…`; `p=[7,9]` |
| 30 | `d1, d2 = j1.output.as_source(), j1.output.as_source()`; `with J: P.pod(d1); P.pod(d2)` | `InconsistentSourceError` |
| 31 | `with J: P.pod(loaded.output.as_source())` | `SourceSpecMismatchError` (system-tag columns) |
| 32 | `c = CachedSource(s, cache_database=db)`; `with J: D.pod(c)` | slot `a`; `d=[6,8]` |
| 33 | `with J: D.pod(c); T.pod(s)` | `InconsistentSourceError` |
| 34 | `with B: D.pod(SourceNode.from_stream(s, name="x")); T.pod(SourceNode.from_stream(s, name="x"))` | 3 nodes, slot `x` |
| 35 | as 34 with `src("a", 3)` and `src("b", 8)` | 3 nodes, slot `x`; same bytes as 34 |
| 36 | as 34 with a second source of another schema | `InconsistentSourceError` (different schemas) |
| 37 | `with B: D.pod(SourceNode.from_stream(src("b", 8), name="x")); T.pod(src("x", 3))` | 3 graph nodes, 4 saved nodes, slots `x`, `x` |
| 38 | as 37 in `J` | 4 graph nodes, 3 saved nodes, slots `x`, `x`; `d=[]`, `t=[9,12]` |
| 39 | `with B: D.pod(src("a", 3), label="a")` | labels `a`, `a_1` |
| 40 | `with J: MergeJoin()(s, s)` | 2 nodes, 1 edge |
| 41 | `with J: D.pod(s, label="r1"); D.pod(s, label="r2"); D.pod(s)` | one node, label `r1` |
| 42 | `j1, j2 = inst(src("first", 3)), inst(src("second", 7))`; `j2.output in j1.dag`; `j1.dag.predecessors(j2.output)` | `False` (both forms); `KeyError` |
| 43 | `a, b = inst(src("first", 3)).output, inst(src("second", 7)).output`; `a == b`, `hash(a) == hash(b)`, `b in j1.dag`, `j1.nodes["output"] is a`, `j1.dag.predecessors(b)`, `j1.dag.successors(j2.slot)` | `False`, `False`, `False`, `True`, `KeyError`, `KeyError`; content hashes differ, pipeline hashes equal |
| 44 | as 43 with `s = src("same", 3)` for both | `True`, `True`, `False` (and `a in j1.dag` `False`), `True`, `KeyError`, `KeyError`; content hashes equal |
| 45 | as 43 with two objects `src("same", 3)` | as 44 |
| 46 | as 43 with `inst()`, `inst()` | `True`, `True`, `True` (and `a in j1.dag` `True`), `True`, 1 predecessor, 1 successor |
| 47 | as 43 with `inst(src("first", 3))`, `inst()` | `False`, `False`, `False`, `True`, `KeyError`, `KeyError` |
| 48 | `j = inst(src("first", 3))`; `j.output in j.dag`, `j.slot in j.dag`, `any(n is j.output for n in j.dag.nodes())`, `j.dag.predecessors(j.output)` | `False`, `False`, `True`, `KeyError` |
| 49 | `with J: D.pod(src("a", 3), label="d")`; `J.d in J.dag`, `J.nodes["d"] is J.d` | `True`, `True` |
| 50 | `j = inst()`; `j.output in j.dag`; `j.bind(sources={"slot": src("first", 3)})`; `j.output in j.dag` | `True`, `True` |
| 51 | `tpl.output in tpl.dag`; `inst().output in tpl.dag` | `True`, `True` |

Every row was run for this document. On the head at `7e393d02`, rows 43 to 47 answer `==`
`True`, `in` `True` and adjacency without error in every case, row 48 answers `True`, and
`job.nodes[label]` raises `KeyError` (rows 43 to 49), because `job.nodes` is keyed by graph
key there.

The follow-up examples use the same notation:

| Rows | Example | Result |
|---|---|---|
| 53–54 | `D.pod(SourceNode.from_stream(s, name="a"), label="d")` and `T.pod(s, label="t")`, in either order | Main returns `d=[]` and `t=[9,12]` on `[3,4]`. Step 3 refuses the second capture. |
| 55–59 | In another live graph capture `tpl.output`, `tpl.slot`, the stream returned when declaring `tpl.output`, or a projection over `tpl.output`. Test both node and slot from a loaded blueprint. | The caller gets the foreign-slot error in section 5.1. |
| 60 | `graph.record_function_pod_invocation(D, object())` | Unknown input type error. |
| 61–62 | Reopen a loaded graph and capture a step. | Loaded receiver error. |
| 63 | Capture a side-effect pod over `s`. | Delivers `3` and `4`. |
| 64 | Read a stored result through `as_source(source_id="derived", tags_as_data={"id": "tag_copy"})` and add one to `tag_copy`. | `[2,3]`. |
| 65 | Capture distinct steps under `d`, one over `a` and one over a projection of `b`. | Both run and are indexed under their original content-hash-ordered labels `d_1` and `d_2`. |
| 66 | Repeat 53 or 54 with `name="alias"`. | Both graph types refuse, naming both slot names. |
| 67 | Use a projection outside the graph and the equivalent step inside it. Create the alias at capture, while binding before or after compile, or while restoring a saved job. | The legacy-identity error precedes recording or binding, inside or outside a recording block. |
| 68 | Declare the same leaf as `a` and `alias`, then pass the leaf directly as `a`. | Refuses with the two-slot diagnostic before adding the third branch. |
| 69 | Try each foreign form through instantiation, bind and the setter. | Refuses before changing bindings. |
| 70 | Capture inside `job.pipeline` from a separate root or its own slot. | Refuses and keeps the original branch on compile. |
| 71 | Capture one declaration in two receivers sequentially or under stacked contexts. | Sequential capture refuses in the second receiver, before or after compile. Stacked capture refuses without changing either graph. |
| 72 | Clash a natural implicit slot name against a step label in both orders and try a numbered label. | Refuses the second object and preserves existing entries. |
| 73 | Bind standalone function and side-effect nodes over independent streams. | Narrower reads keep metadata and load-only runs refuse delivery. |
| 74 | Capture separately built `double` streams over one source, labelled `first` and `second`. Feed both into `plus` and feed the second result into `finish`. | The second capture raises with both inferred slot names. The first result remains `[7, 9]`. |
| 75 | Use a matching schema example or schemas alone, capture in either order, and bind distinct inputs together or separately to an unbound instance. | Both branches return main's rows in sync and async. |
| 76 | Access `Pipeline.graph` or `PipelineJob.graph` before or after compile. | **Removed (developer, 2026-11-29)**. The DAG and label mapping expose the compiled topology and nodes. |
| 77 | Count the slot and step records offered by successive captures. | One slot and one step per branch. |
| 78 | Attempt to edit through the former public NetworkX graph. | **Removed (developer, 2026-11-29)**. The pipeline API is the supported way to change a pipeline. |
| 79 | Bind a replacement source and an incompatible pipeline or result database while a function is still pending. Repeat after compiling an independent branch. | Failure preserves the job’s public state and registries. A subsequent valid binding compiles and runs. |
| 80 | Use the public vertex collection with main’s `dict_keys` operations, and pass a held vertex to NetworkX’s singleton path check. | Main’s collection results and a successful path check. |
| 81 | Insert a foreign compiled node or invocation stream with `dag.add_node` or `dag.add_edge`, then offer it to capture. | The edit raises `TypeError` before changing the topology. Capture raises the diagnostic from row 55 or 57. |
| 82 | Subclass `Join` and capture it over `(a, b)` then `(b, a)` using the same roots. Read `adjusted` from the second call. | The run computes two rows, `adjusted` exposes `[206, 307]` in either mode, and a load-only run exposes the same rows. Main and step 3 save identical bytes. |
| 83 | Override `argument_symmetry` with a tuple and select its first operand. Reverse the two inputs with distinct values. | Both graph kinds expose `first=[6,8]` and `second=[16,18]` in either mode. Main exposes only `first`. |
| 84 | Submit the mismapped outputs via a new invocation graph or a replacement of a valid export. | Both receivers reject the foreign output as in row 55. The unmodified export reconstructs all three vertices. |
| 85 | In a second blueprint capture, compare the held compiled step and the original invocation stream. | The compiled step is refused and the saved blueprint is byte-identical before and after that capture. The original invocation stream saves main's bytes and both revisions expose `[7, 9]`. |
| 86 | Capture from a standalone join descriptor and bind its implicit slot to a concrete source. | Blueprint topology and saved bytes equal main's. Both modes expose `[8,9]`. |
| 87 | Hold a projection over a standalone join and attempt a same-schema rewire or a rewire that adds a data column. Separately, refresh the descriptor's schema and exit an empty capture block. | The setter refuses both rewires. The context exit refuses the changed schema. Both errors preserve the saved blueprint. Early and late consumers still read the original slot in sync and async. |

## 9. Which rule would have prevented each review's finding

| Review and finding | Wrong result without an error? | Rule |
|---|---|---|
| First, 1: one object bound to two slots doubled the status rows | A stored value moved | R2: refused in step 3 (Q4); R3: the run is grouped as `main` groups it |
| First, 2: DAG adjacency returned tuples | No (public type) | Property test: listings equal `main`'s |
| First, 3: a custom operator's key changed after a rebind and recompile | No (addresses moved) | R3: keys fixed at capture |
| Second, 1: saving a blueprint after a rebind rewrote its wire key | A saved value moved | R3: the wire key is read at capture and kept |
| Second, 2: the DAG lost a vertex through `dict.fromkeys` over nodes | Listing lost a node | R2: no node `__eq__` or `__hash__` in the graph layer |
| Third, 1: two raw streams merged before they were named | **Yes** | R1: names first, then comparison |
| Third, 2: a saved blueprint took the wrong representative and repeated an edge | A saved value moved | R3: saved as `main` projects it |
| Third, 3: a node of another instance was looked up by content | No (membership) | Section 2 (4): public object membership is refused (Q5) |
| Fourth: slots of two instances merged; one branch ran on the other source | **Yes** | R1: foreign objects are refused in a `Pipeline` (Q1) |
| This document, row 38: a bound root source merged into an unbound slot of the same name | **Yes** | R2: one leaf object per slot name (Q3) |

## 10. Decided by the worker, for the developer to check

The developer's answers left these points open; each was decided conservatively:

1. **Q4 applies to jobs only.** One source object declared under two explicit names in a
   *blueprint* (`SourceNode.from_stream(s, name="x")` and `name="y"`) stays accepted: a
   blueprint declaration binds nothing, and the defect of rows 6 and 7 is a run reading one
   bound object through two slots. Binding the instance's two slots to one object is refused
   at `bind` (row 6). The blueprint part of
   `tests/test_hashing/test_identity_chains.py::test_slots_keep_their_names_across_bindings`
   and `test_unbound_blueprint_names_all_upstream_slots` stay valid.
2. **Where Q4 is checked in a job.** At capture (the step that brings the second slot), at
   `bind` on the state after the whole call (so a one-call swap or rotation is accepted),
   at each `bound_source` setter call (so a rotation one setter at a time is refused at the
   step that puts one object on two slots), at `from_pipeline(..., sources=...)`, and at
   `PipelineJob.load`: a saved file whose slots hold identical source configs (which `main`
   rebuilds as one object) is refused with the same error, since two rebuilt objects would
   be refused by PR 577.
3. **Standalone job slots and prebuilt streams over a foreign object.** A `SourceJobNode`
   that belongs to no job (row 52) is refused in a `Pipeline` as another job's slot is, as
   `main` refuses it in a `PipelineJob`. A stream built outside the graph over another job's
   node or slot is refused too. This mirrors `main`'s `PipelineJob` stopgap.
   `node.as_source()` ends the walk and stays accepted (row 29).
4. **The leaf object of an explicit slot** declared from a stream is that stream (section 4),
   so row 34 (one stream declared twice under `x`) stays one slot and row 35 (two streams) is
   refused.
5. **Foreign object membership is refused** (section 7.2). The developer accepted the
   breaking change on November 29, 2026.
6. **Row 4, 11 and 41 labels** follow Q6 (b): `main`'s smallest label in step 3, the most
   recent explicit label in step 4.

### Decisions for the developer

**Rows 53–54.** The developer confirmed the refusal in either order on November 29, 2026.
ITL-1553 tracks acceptance with one bound slot and both branches running once source and
stream equivalence is defined. The third
review tested both orders in sync and async, with and without compilation between
captures. Main has two live slots named `a`, leaves the declaration unbound and
reports a partial run. It stores two triple results and two corresponding pipeline
records, with `declared=[]` and `direct=[9,12]`. PR head `afd1c7ad` completed both
branches, added `declared=[6,8]` and stored two double results and their pipeline
records. The saved job changed from 6,857 to 6,841 bytes with version and run ID
pinned. The run URI changed from `job@af03287e39c266ad` to `job@3dd6f83f7f5c657e`.
CSV/Delta reads in both directions reproduced the writer’s stored rows. Approving
the alternative would accept the saved-byte, run-URI and stored-row changes.

**Row 85.** Step 3 refuses late capture from a compiled blueprint step. Enabling the
direct link would save three vertices with an edge from `first` to `second`.
Main saves four vertices with a separate implicit slot feeding `second`. In the sync and async review fixture,
with the writer version pinned, the saved blueprint would change from 6,317 to
5,114 bytes. With only the original source bound, `second` would return `[7, 9]`
instead of `[]`. The original invocation stream already saves identical
5,123-byte blueprints and returns `[7, 9]` on both revisions.

**Row 87.** Step 3 keeps a captured blueprint's slot declaration and wire keys
fixed. Replacing descriptor inputs requires a new descriptor. Reassigning the
same input objects in the same positions has no effect. If current source metadata
changes a held slot's schema, recompilation raises before replacing the compiled
graph. A future alternative could snapshot the captured declaration and project
downstream legacy keys through the original input identities, allowing the live
descriptor to be rewired independently. That would require defining which
downstream captures use the snapshot and which use the new descriptor identity.
Refreshing a held slot in place would change the binding contract and stored
addresses. Even a schema-preserving rewire can change a downstream wire key while
keeping the same topology and rows.

## 11. Questions and the developer's answers (2026-11-29)

**Q1. Is capturing a node or slot of another job into a blueprint supported in 0.4.0?**
Answer, 2026-11-29: **(b) refuse**. "agree on refusing this right now until we can properly
and consistently name the slot." Refused in a `Pipeline` with `main`'s `PipelineJob` error and
remedy (pass the source itself, or `node.as_source()`). Turned on again with consistent slot
naming (ITL-1700). Rows 21 to 28 change.

**Q2. If Q1 is (a): does a bound slot of another instance enter as its slot name or as an
implicit slot of its content?** Answer, 2026-11-29: **moot** (Q1 is (b)).

**Q3. An explicit slot and a root source that take the same name (rows 37 and 38).** Answer,
2026-11-29: **(a) refuse at capture**, at the step that brings the second leaf, naming the
slot and both leaves. "I agree that should have been recognized as a clear error at the step
T.pod(src("x",3)) as there is already a bound slot "x" and the new src is not the same as the
currently bound source (what constitutes equivalent is a subject of a future case but at
least judging by not being equal instance is conservatively safe although a bit too
refusing)."

**Q3b. Is one rule enough: a slot name has exactly one leaf object?** Answer, 2026-11-29:
**(a)**. "I agree with (a) -- one slot should be bound to exactly one source identity. Until we
make equivalence relationship between sources more well-established ... we should determine
identity of a source by object instance." Rows 12, 19 and 35 change. The follow-up is ITL-1553
(sources and streams answer whether two objects are the same source).

**Q4. One source object on two slots (rows 6 and 7).** Answer, 2026-11-29: **(b) refuse until
step 6**. "OK for 4 I agree to refuse it until the proper fix comes in." This amends D31's
choice to keep `main` there.

**Q5. Is an object recorded by another graph a member of this graph (row 42)?** Answer,
2026-11-29: initially **(a)**. The later decision on the same day refuses `in` until
membership semantics are settled and accepts the breaking change.

**Q6. The most recent explicit label changes saved labels in rows 4, 11, 12, 23 and 41.**
Answer, 2026-11-29: **(b)**. "Q6 ok with (b) -- and later change the saved labels." `main`'s
label choice stays in saved files in step 3; step 4 brings the most recent explicit label.

**On identity (D50 (a), with a condition).** Answer, 2026-11-29: "How we refer to it vs how
we establish equivalence are two separate things -- we refer to and talk about the node object
via the label access. However the 'identity' of that node should be determined by node content
hash in pipeline job"; "in Pipeline template, a node should be identified by their node hash";
"It's just that membership must be more carefully taken"; and the total identity of
structural, source and name chains, with "'In' should be very carefully used and likely we
should provide more descriptive membership methods". Recorded in sections 2 and 3.

## 12. Test plan

One named test per row through the public API, in `tests/test_pipeline/test_capture_boundary.py`
and, for the cross-revision row 65, `tests/test_pipeline/test_step3_main_compatibility.py`.
Each asserts what its row decides: the slot names, the graph keys (equal or different as the
"Same node" column says), the rows after a run where the graph runs, the saved bytes against
a file frozen from `main` (labels as `main`'s, Q6), or the refusal's error type and the slot
and leaves its message names. A refused row also asserts that nothing was recorded or bound
(the graph's nodes, edges, labels, capture registries and bindings equal those before the refused call). Each row runs
sync and async where the graph runs.

| Row | Test | Decision asserted |
|---|---|---|
| 1 | `test_r01_step_inside_graph` | Accept |
| 2 | `test_r02_own_node_later_capture` | Accept |
| 3 | `test_r03_root_once` | Accept |
| 4 | `test_r04_same_object_same_pod` | One node, label `d1` |
| 5 | `test_r05_same_object_two_pods` | Accept |
| 6 | `test_r06_one_object_two_slots_bind_refused` | Refused at `bind`; both slots keep their bindings |
| 7 | `test_r07_one_object_two_slots_capture_refused` | Refused at the step bringing `y` |
| 8 | `test_r08_equal_content_objects_refused` | `main`'s error |
| 9 | `test_r09_one_name_other_keys_refused` | `main`'s error |
| 10 | `test_r10_prebuilt_once` | Accept |
| 11 | `test_r11_prebuilt_same_object_twice` | One node, label `p1` |
| 12 | `test_r12_prebuilt_equal_builds_refused` | Refused, names the slot and both streams |
| 13 | `test_r13_prebuilt_other_content` | Accept |
| 14 | `test_r14_prebuilt_and_its_root` | Accept |
| 15 | `test_r15_prebuilt_over_own_slot_refused` | `main`'s error |
| 16 | `test_r16_raw_without_system_tags_refused` | `main`'s error |
| 17 | `test_r17_raw_once` | Accept |
| 18 | `test_r18_raw_two_distinct` (job and blueprint) | Accept |
| 19 | `test_r19_raw_two_equal_refused` | Refused |
| 20 | `test_r20_other_job_into_job_refused`, `test_executed_foreign_slot_refused_at_capture` | `main`'s error for direct foreign slots and nodes. Both receivers also refuse slot outputs backed by a table or buffered rows. |
| 21 | `test_r21_other_job_bound_node_refused` | Refused, `main`'s text for a pipeline |
| 22 | `test_r22_other_job_unbound_node_refused` | Refused |
| 23 | `test_r23_instances_same_binding_refused` | Refused |
| 24 | `test_r24_instances_other_binding_refused` | Refused |
| 25 | `test_r25_other_job_bound_slot_refused` | Refused |
| 26 | `test_r26_other_job_unbound_slot_refused` | Refused |
| 27 | `test_r27_instance_slots_other_binding_refused` | Refused |
| 28 | `test_r28_loaded_job_node_refused` | Refused; also a prebuilt stream over it |
| 29 | `test_r29_derived_source` | Accept |
| 30 | `test_r30_two_derived_objects_refused` | `main`'s error |
| 31 | `test_r31_loaded_derived_source_refused` | `main`'s error |
| 32 | `test_r32_cached_source` | Accept |
| 33 | `test_r33_cached_and_wrapped_refused` | `main`'s error |
| 34 | `test_r34_slot_name_same_leaf` | Accept, one slot |
| 35 | `test_r35_slot_name_other_leaf_refused` | Refused |
| 36 | `test_r36_slot_name_other_schema_refused` | `main`'s error |
| 37 | `test_r37_slot_and_root_name_blueprint_refused` | Refused at the root's step |
| 38 | `test_r38_slot_and_root_name_job_refused` | Refused at the root's step |
| 39 | `test_r39_slot_name_equals_step_label`, `test_r39_automatic_step_shares_its_new_slot_name` | Main’s exact slot and step labels, and both run modes |
| 40 | `test_r40_merge_join_repeated_input` | Accept |
| 41 | `test_r41_label_kept_as_main` | One node, label `r1` |
| 42 | `test_r42_foreign_object_lookup` | Object membership refused. Foreign adjacency raises `KeyError`. |
| 43 | `test_r43_instances_different_sources` | Object membership refused. Different nodes compare unequal and have distinct hashes. Label access and foreign adjacency follow row 42. |
| 44 | `test_r44_instances_same_source_object` | Object membership refused. Equal nodes retain equal hashes. Own adjacency answers and foreign adjacency raises `KeyError`. |
| 45 | `test_r45_instances_equal_source_objects` | Object membership refused. Equality, hashing and adjacency follow row 44. |
| 46 | `test_r46_unbound_instances` | Object membership refused. Unbound nodes compare equally. Foreign adjacency raises `KeyError`. |
| 47 | `test_r47_bound_and_unbound_instance` | Object membership refused. Bound and unbound nodes compare unequally. Foreign adjacency raises `KeyError`. |
| 48 | `test_r48_own_node_after_from_pipeline_bind` | Own-node membership and adjacency answer after instantiation and binding. |
| 49 | `test_r49_own_node_captured_job` | Own-node membership and adjacency answer for a directly captured job. |
| 50 | `test_r50_own_node_unbound_then_bind` | Own-node membership and adjacency answer before and after binding. |
| 51 | `test_r51_blueprint_membership` | The blueprint accepts its own node and refuses the instance’s node. |
| 52 | `test_r52_standalone_job_slot_into_blueprint_refused` | Refused |
| 53–54 | `test_r53_r54_mixed_capture_refused` | Second capture refused in both graph types and both orders, with and without compile between calls. ITL-1553 tracks acceptance. |
| 55 | `test_r55_foreign_blueprint_node_refused` | Foreign-object refusal |
| 56 | `test_r56_foreign_blueprint_slot_refused` | Foreign-object refusal |
| 57 | `test_r57_foreign_blueprint_invocation_stream_refused` | Foreign-object refusal |
| 58 | `test_r58_prebuilt_over_foreign_blueprint_refused` | Foreign-object refusal |
| 59 | `test_r59_loaded_blueprint_object_refused` | Foreign-object refusal |
| 60 | `test_r60_unknown_capture_input_refused` | Unknown-input refusal |
| 61 | `test_r61_capture_into_loaded_blueprint_refused` | Capture refusal |
| 62 | `test_r62_capture_into_loaded_job_refused` | Capture refusal |
| 63 | `test_r63_side_effect_over_root` | Accept, both deliveries |
| 64 | `test_r64_stored_source_with_promoted_tags` | Accept, both rows |
| 65 | `test_r65_duplicate_explicit_labels_and_public_lifecycle_match_main` | Main's labels, listings, rows and observer addresses |
| 66 | `test_r66_same_leaf_different_mixed_slot_names_refused` | Refused in both orders |
| 67 | `test_r67_slot_and_step_legacy_alias_refused`, `test_bind_namespace_cross_product`, `test_r67_rebind_checks_current_step_identity`, `test_r67_binding_checks_pending_capture`, `test_r67_instantiation_checks_bound_execution_roles`, `test_r67_load_checks_restored_execution_roles` | Both capture orders and receivers, pending and compiled binding routes, and a warmed step identity after rebinding |
| 68 | `test_r68_implicit_name_matches_one_of_two_explicit_slots` | Refused before a third branch |
| 69 | `test_r69_foreign_live_binding_refused`, `test_executed_foreign_slot_refused_at_binding`, `test_job_binding_refuses_descriptor_rewire_to_live_slot`, `test_detached_binding_descriptor_can_be_rewired` | All three binding entry points refuse foreign live inputs, including executed slot outputs. A live descriptor's proposed slot dependency is refused. After rebinding detaches the descriptor, both run modes preserve the rewired descriptor's rows and the receiving job's replacement rows, as on main. |
| 70 | `test_r70_capture_into_job_derived_blueprint_refused` | Refused and compiled blueprint preserved |
| 71 | `test_r71_foreign_declaration_refused_at_capture`, `test_r71_stacked_capture_refuses_without_recording` | Sequential and stacked receivers, with graph and registry snapshots |
| 72 | `test_r72_slot_and_step_name_collision_refused`, `test_r72_generated_step_name_is_reserved` | Refused before changing the graph |
| 73 | `test_meta_columns_of_a_narrower_stream_are_kept`, `test_a_load_only_run_refuses_a_source_slot_bound_to_a_side_effect_node` | Binding preserves metadata and load-only runs refuse delivery |
| 74 | `test_r74_equal_prebuilt_streams_with_different_inferred_names`, `test_r74_invocation_import_validates_its_slots`, `test_r74_prepared_invocation_validates_current_records`, `test_execution_identity_matrix` | Both receivers refuse the alias before publication, including imported slots and delayed recording. The first branch keeps main's rows in both modes. |
| 75 | `test_r75_schema_only_slot_binds_independently` | Main's rows with a matching example or schemas alone, both capture orders and both binding routes |
| 76 | `test_public_graph_attribute_is_removed` | **Removed (developer, 2026-11-29)**. Label access and DAG adjacency remain available. |
| 77 | `test_r77_capture_reads_each_invocation_a_constant_number_of_times` | Linear execution-role record visits during capture |
| 78 | `test_public_graph_attribute_is_removed` | **Removed (developer, 2026-11-29)**. The former edit surface is gone. |
| 79 | `test_r79_pending_bind_storage_refusal_is_atomic` | The proposed pipeline or result database is refused before sources, database views or job registries change. |
| 80 | `test_r80_public_dag_vertex_operations_match_main`, `test_public_dag_refuses_internal_key_strings` | The vertex collection matches main’s dictionary-key operations on held vertices. Internal key strings are absent from public membership queries and raise `KeyError` in vertex lookups. |
| 81 | `test_r81_public_dag_rejects_foreign_insertions` | Both receivers reject foreign vertex and edge insertion before mutation and keep the capture diagnostic. |
| 82 | `test_r82_reversed_custom_join_keeps_downstream_rows`, `test_custom_operator_execution_matrix` | Both run modes keep the second call's downstream rows, and job files match main. |
| 83 | `test_r83_ordered_custom_operator_keeps_both_branches`, `test_custom_operator_execution_matrix`, `test_saved_jobs_read_each_others_stores` | Reversal of a declared tuple produces a separate branch. Both revisions read the results in either revision's saved job. |
| 84 | `test_r84_import_refuses_a_foreign_invocation_output` | A foreign output cannot claim a prior output position in either receiver. |
| 85 | `test_r85_refuses_late_capture_of_compiled_blueprint_step`, `test_blueprint_capture_boundary_against_main` | Both modes verify the atomic refusal and compare the original invocation stream's topology, rows and bytes against main. |
| 86 | `test_blueprint_capture_boundary_against_main` | A standalone descriptor's topology, rows and saved bytes match main in both modes. |
| 87 | `test_r87_refuses_rewiring_a_captured_descriptor`, `test_r87_compile_refuses_a_changed_slot_schema` | Both modes refuse identity-changing rewires and schema-changing recompiles, preserve saved bytes, and run through the original slot. |

Property tests:

- `test_object_membership_requires_label_access` checks foreign streams, compiled nodes
  and invocations on both receivers. Label lookup and label membership remain usable.
- `test_graph_layer_uses_no_node_equality`: replace `__eq__` and `__hash__` of `StreamBase`,
  `SourceNodeBase` and `PodInvocation` with functions that raise, except inside the one
  `main`-compatible projection used for saving and the run URI, and when comparing
  the public `frozenset` results. Run the original accepted capture matrix
  through capture, compile, bind, run, save, load and `clear_cache`.
- `test_public_listings_equal_main`: for every accepted row, `job.nodes`, `dag.nodes()`,
  `dag.edges()`, adjacency, `source_pods` and the saved file equal those of the frozen `main`
  output, compared as sets of labels and slot names (order is not a result). The row 65
  probe also compares lookup, ancestor and degree queries, stored bytes, and observer
  start and end addresses and run URIs against `origin/main` in independent interpreters.
  It covers capture, compile, run, rebind, load and cache clearing, with sync and async runs.
- `test_public_equality_equals_main`: for rows 43 to 51, `==` and `hash()` equal `main`'s.
- `test_keys_fixed_at_capture`: for rows 3, 34 and a custom operator, the graph keys and
  wire keys are equal before and after a bind, a rebind and a recompile.
- `test_capture_namespace_cross_product` crosses every ordered pair of fourteen
  capture kinds and reuses the exact same object for each kind. It runs in sync
  and async modes for 420 cases. Each accepted pair checks both branches against
  main's non-empty rows. Each rejected pair checks the named capture error and
  the preserved graph. A foreign object offered first is refused before it can
  hold the name. In the matrix, hash-derived candidates share a test name so
  dissimilar kinds can clash. Rows 12, 19, 67 and 72 exercise natural names and
  hashes without overriding name derivation.
- `test_bind_namespace_cross_product` covers slot/step aliases, one object on two slots
  and equal or distinct prebuilt and raw streams, through instantiation, bind and setter.
  These 36 sync and async cases preserve
  registries, sources, modification times, the database and the previous branch outputs.
- `test_execution_identity_matrix` adds 504 cases for inferred, explicit, and mixed
  names, roots, prebuilt streams, and declarations, equal and distinct content,
  both orders, both graph kinds, and sync and async. It covers direct capture,
  instantiation from a blueprint, batch binding, and slot assignment. Accepted
  cases compare both downstream branches with main. Refused cases compare the
  prospective operation's before and after state.
  Row 75 adds 16 cases spanning declarations from matching examples or schemas alone,
  both capture orders, immediate or later binding, and both run modes.
- `test_custom_operator_execution_matrix` adds 96 cases for six user-defined
  commutative, ordered, and unary operators, including symmetry and identity
  overrides. It crosses both input orders, shared and distinct sources, direct
  job capture and live blueprints, and sync and async. Each successful live and
  load-only run exposes main's two downstream rows. Saved and re-saved jobs
  compare byte for byte with main for commutative and unary operators. Ordered
  cases verify distinct reversed vertices and byte-stable re-saves because main
  used commutative hashes for these operators.
- The 48 mutation cases cross rewire, bind, rebind and recompile with a new
  slot or step, distinct or equal legacy identities, and identities that move
  away from their previous value. The five matrices cover 1,104 cases.
- The boundary matrices add 14 cases covering ordered branches, foreign
  invocation substitutions, and late and standalone blueprint captures.
  Six Delta store cases verify both read directions, in both run modes, for
  functions and for commutative and ordered custom operators. Function and
  commutative job bytes match across revisions.
- Refused capture rows compare snapshots with `refused` or equivalent assertions,
  covering graph nodes and edges, capture registries, labels and bindings. Stacked tracker
  refusals compare both receivers and show that the declaration can be used afterward.

## 13. What steps 4, 5 and 6 change

**Step 4** (saved files carry the new hashes). The "Saved" column changes for every accepted
row: the wire key becomes the graph key, and a saved slot records its name and its source
identity. Saved labels take the most recent explicit label (rows 4, 11 and 41; Q6). The slot
names and the "Same node" column do not change. Implicit names still follow D43.

**Step 5** (the switch). Content digests move, so every implicit name `<label>:<digest>`
(rows 10, 11, 13, 14, 17 and 18) changes. ITL-1700 decides content-independent names before
then or with it, and with them turns rows 21 to 28 and 52 on again.

**Step 6** (lift the two-slot refusals).
- Rows 6 and 7: accepted; both branches run; equal-content nodes write if missing (DQ1).
- Rows 8, 30 and 33: two equal objects under one slot name refer to one slot and are
  accepted (section 6 of the three-chain document), once ITL-1553 defines when two objects
  are the same source. Rows 12, 19 and 35 follow the same rule. Under differently named slots,
  two equal objects are accepted as two slots.
- Row 9 stays refused while the two readings take one slot name (ITL-1506).
- Row 15 (a prebuilt stream over the job's own slot) stays refused until capture can match
  the slot (ITL-1470, ITL-1387).
- Rows 37 and 38 stay refused: no change is planned.
