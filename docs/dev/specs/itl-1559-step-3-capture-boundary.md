# Step 3 capture boundary (ITL-1559)

Status: specification under review, 2026-11-28. The implementation of step 3 (PR 662) is
paused until this document is decided. It extends `itl-1559-three-chain-hash.md` (the three
chains, the decisions and the step table). That document decides what happens inside a
graph. This one decides what happens when something enters a graph.

## 1. Why this document exists

Step 3 keys the graph by `node_hash`. Four independent reviews of PR 662 failed it. Three of
them found a route that gives a wrong result without an error. Each time, something from
outside the graph (a node of another job, a prebuilt stream, a second slot on one source)
entered the graph and was merged with a different node. The last implementation round put a
rule inside the graph: a node's identity is its graph key. The remaining faults are at the
boundary, where things are captured. No document decided that boundary. This one does, as a
table of every way in and a few rules that produce the table.

Constraints already decided by the developer:

- No stored value moves in step 3. Run URIs, stored rows and saved bytes equal `main`'s,
  except the label rules of section 2.2 of the three-chain document (BL16 numbering; see Q6
  for the most recent explicit label).
- D43: an implicit slot of a prebuilt stream is named `<label>:<digest of its content hash>`
  for now. Content-independent implicit names are ITL-1700.
- D31: `main` refuses one source object on two slots in some routes and a second object with
  an equal content hash (PR 577). Step 6 lifts both. Step 3 leaves them exactly as on `main`.
- Slot model direction (ITL-1559): `g.pod(source)` derives a slot, registers it, and binds
  it if unbound; the node label names the slot.

## 2. Terms

- **Graph**: a `Pipeline` (a blueprint) or a `PipelineJob`, while it records steps.
- **Capture**: recording a step into a graph, `pod(stream)` inside `with graph:`. Every
  input of the step is either a node this graph already holds or a new **leaf**.
- **Leaf**: an input the graph does not trace further back. It becomes a slot.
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

## 3. The rules

Four rules generate the table in section 4.

**R1. The receiving graph names every leaf, at capture, before anything is compared.**
The name comes only from the leaf and from what the user passed: the explicit name if one
was given; the `source_name` of a root source or source wrapper; otherwise
`<label>:<content digest>`, with `main`'s content hash read once at capture (D43). A name,
key or label that another graph gave the object is never the leaf's name.

**R2. Two captures are the same node if and only if the receiving graph computes the same
graph key for them.** For a leaf, that is the same slot name and the same pipeline hash. For
a step, the same pod and the same input keys in the order of section 2.3 of the three-chain
document. Leaves that receive one slot name must agree. They must have one schema, and
either be one object, be equal by content digest (an implicit slot, whose name holds the
digest), or both be schema-only declarations. Otherwise capture refuses, before anything is
recorded. No graph container uses Python `__eq__` or `__hash__` of a node, stream or
invocation.

**R3. Keys are fixed at capture, and only this graph's keys are used.** A graph key published
by another graph (a compiled key, another job's node hash) is never used as this graph's
key, and an object this graph did not record is not one of its members. A key is not
recomputed after a bind, a rebind or a recompile. The wire key is `main`'s content hash read
at capture and kept. The saved file, the run URI and the run's stored rows are projected
from the graph exactly as `main` builds them: the same representative node for each wire
key, the same edge set, the same execution grouping.

**R4. What this document does not decide is refused.** Where `main` refuses, step 3 keeps
`main`'s error. Where `main` gives an inconsistent answer, step 3 refuses with an error that
names the slot and the two leaves.

## 4. The table

Notation for the snippets: `s = DictSource([...], source_id="a", tag_columns=["id"],
tag_only_columns=True)`; `D`, `T`, `P` are function pods; `J = PipelineJob("j",
database=db)`; `B = Pipeline("p")`; `tpl` is a blueprint with slot `slot` feeding step
`output`; `inst(s) = PipelineJob.from_pipeline(tpl, sources={"slot": s})`. "Leaf key"
means `node_hash_v1(pipeline hash, ("slot", name))`.

Every "Main today" cell was run on `origin/main` at `2b4d30dc` through the public API (one
script per case, outside the repository). "Head today" is PR 662 at `e06ae8f2` with the same
script. Section 5 lists each snippet with its raw result.

| # | What enters the graph | Main today (run) | Head today | Slot name (R1) | Same node when (R2) | Saved (R3) | Decision |
|---|---|---|---|---|---|---|---|
| 1 | A pod applied to a stream built inside this graph | 3 nodes, rows correct | = main | The root's `source_name` | Same pod and same input keys | = main | Accept |
| 2 | A node of this job, used in a later capture | 3 nodes, rows correct | = main | No new leaf | The held node's key | = main | Accept |
| 3 | A root source object, once | Slot `a`, rows correct | = main | `source_name` (`a`) | One leaf | = main | Accept |
| 4 | One source object, same pod twice, labels `d1`, `d2` | One node, label `d1` | One node, label `d2` | `a` | Equal keys: one node | = main except the label (Q6) | Accept, one node, most recent label |
| 5 | One source object, two pods | 3 nodes | = main | `a`, one slot | The two steps differ by pod | = main | Accept |
| 6 | One source object bound to two declared slots (`bind`) | Accepted. 4 nodes; `rb` reads zero rows after the run (ITL-1442) | = main | `a` and `b`, as declared | Different slot names: different nodes | = main | Keep `main` (D31); Q4 |
| 7 | One source object on two explicit slots at capture | Accepted. 4 nodes; `ry` reads zero rows | = main | `x` and `y` | Different slot names | = main | Keep `main` (D31); Q4 |
| 8 | Two source objects with equal content hash (also: one `source_id`, other rows) | Refused, `InconsistentSourceError` (PR 577) | = main | `a` for both | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 9 | Two sources with one `source_name` and other key columns, job or blueprint | Refused, `InconsistentSourceError` (ITL-1506) | = main | `a` for both | Would be one slot | Nothing | Refuse, `main`'s error |
| 10 | A prebuilt stream (built outside any graph), once | Implicit slot `double:<digest>` | = main | `<label>:<content digest>` (D43) | One leaf | = main | Accept |
| 11 | The same prebuilt stream object, twice | One slot, one step node | = main, label `p2` | `double:<digest>` | Equal keys: one node | = main except the label (Q6) | Accept |
| 12 | Two prebuilt streams, equal pipeline hash, equal content | One slot, one step node | = main, label `p2` | One name (equal digest) | Equal keys: one node | = main except the label (Q6) | Accept |
| 13 | Two prebuilt streams, equal pipeline hash, other content | Two slots, rows correct | = main | Two names (digests differ) | Different names | = main | Accept |
| 14 | A prebuilt stream over a root also captured directly | Two slots (`a`, `double:<digest>`) | = main | `a`; `double:<digest>` | Different names | = main | Accept |
| 15 | A prebuilt stream over this job's own slot | Refused, `InconsistentSourceError` (ITL-1559 stopgap) | = main | None | - | Nothing | Refuse, `main`'s error |
| 16 | A raw `ArrowTableStream` without system tags, in a job | Refused at bind, `SourceSpecMismatchError` | = main | `ArrowTableStream:<digest>` | - | Nothing | Refuse, `main`'s error |
| 17 | A raw `ArrowTableStream` with system tags, once | Implicit slot, rows correct | = main | `ArrowTableStream:<digest>` | One leaf | = main | Accept |
| 18 | Two raw streams, other content (job or blueprint) | Two slots, rows 6 and 8 | = main (fixed after the third review) | Two names | Different names | = main | Accept |
| 19 | Two raw stream objects, equal content | One slot | = main | One name | Equal names: one slot | = main | Accept |
| 20 | A node or slot of another job, captured into a `PipelineJob` (bound or unbound) | Refused, `InconsistentSourceError` (ITL-1559 stopgap) | = main | None | - | Nothing | Refuse, `main`'s error |
| 21 | A bound node of another job, captured into a blueprint | Implicit slot `output:<digest>` | = main | `output:<content digest>` | One leaf | = main | Q1: refuse (recommended) or accept as `main` |
| 22 | An unbound node of another job, into a blueprint | Implicit slot `output:<schema digest>` | = main | `output:<content digest>`; unbound, so schema-based | One leaf | = main | Q1 |
| 23 | Nodes of two instances, same binding, into one blueprint | One slot, one step node | = main, label `p2` | One name (equal digest) | Equal names: one node | = main except the label (Q6) | Q1 |
| 24 | Nodes of two instances, different bindings, into one blueprint | Two slots, two steps | **Two nodes: one input lost, no error** | Two names (digests differ) | Different names | = main | Q1. Under R1 and R3, never one node |
| 25 | A bound slot of another job, into a blueprint | Implicit slot `slot:<digest>` | = main | `slot:<content digest>` (Q2) | One leaf | = main | Q1, Q2 |
| 26 | An unbound slot of another job, into a blueprint | Implicit slot `slot:<schema digest>` | = main | `slot:<content digest>` | One leaf | = main | Q1, Q2 |
| 27 | Slots of two instances, different bindings, into one blueprint (fourth review) | Two slots; rows `[6, 8]` and `[16, 18]` | **Two nodes; `from_second` runs on the first source, `[6, 8]`, no error** | Two names | Different names | = main | Q1. Under R1 and R3, never one node |
| 28 | A loaded job's node, into a blueprint | Implicit slot `output:<digest>`; same bytes as row 21 | = main | `output:<content digest>` | One leaf | = main | Q1 |
| 29 | `node.as_source()` of another job's node | Slot named by the derived source name | = main | `source_name` (`semantic_v1:<hex>`) | One leaf | = main | Accept |
| 30 | Two `as_source()` objects of one node | Refused, `InconsistentSourceError` (PR 577) | = main | One name | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 31 | `as_source()` of a loaded job's node, into a job | Refused, `SourceSpecMismatchError` (pre-existing) | = main | - | - | Nothing | Refuse, `main`'s error; out of scope |
| 32 | A `CachedSource` | Slot named by the wrapped source | = main | Wrapped `source_name` | One leaf | = main | Accept |
| 33 | A `CachedSource` and its wrapped source together | Refused, `InconsistentSourceError` (PR 577) | = main | One name | Would be one slot | Nothing | Refuse, `main`'s error (D31) |
| 34 | An explicit slot name repeated, same leaf | One slot | = main | `x` | Same name and schema: one slot | = main | Accept |
| 35 | An explicit slot name repeated, other leaf, same schema (blueprint) | One slot | = main | `x` | Both schema-only: one slot | = main | Accept |
| 36 | An explicit slot name repeated, other schema | Refused, `InconsistentSourceError` | = main | `x` | Would be one slot | Nothing | Refuse, `main`'s error |
| 37 | An explicit slot and a root source with the same name, blueprint | **Inconsistent**: 3 graph nodes, 4 saved nodes, two slots named `x` | One slot `x`, 3 saved nodes | `x` for both | Would be one slot | Nothing | Refuse (R4); Q3 |
| 38 | An explicit unbound slot and a bound root source with the same name, job | **Inconsistent**: two slots named `x`, 4 graph nodes, 3 saved | **One unbound slot; `t` reads zero rows, no error** | `x` for both | Would be one slot | Nothing | Refuse (R4); Q3 |
| 39 | A slot name equal to a step label | Step relabelled `a_1` | = main | `a` | - | = main | Accept |
| 40 | One input twice in an ordered operator, `MergeJoin()(s, s)` | One slot, one edge; running raises (disclosed) | = main, positions `(0, 1)` | `a` | One leaf, two positions | = main | Accept |
| 41 | One step declared `r1`, then `r2`, then unlabelled | One node, label `r1` | One node, label `r2` | `a` | Equal keys: one node | = main except the label (Q6) | Accept, label `r2` |
| 42 | A foreign object looked up in a graph (`j2.output in j1.dag`, adjacency) | `False`; adjacency raises `KeyError` | `True`; adjacency answers | - | Not a member (R3) | - | `main`'s answer; Q5 |

Counts: 42 rows. Head today differs from `main` in rows 4, 11, 12, 23 and 41 (the label
rule, Q6), in row 42 (a decided change in the third review's fix, Q5), and in rows 24, 27, 37
and 38. Rows 24, 27 and 38 give a wrong result without an error on the head.

## 5. Snippets and raw results on `main`

Each line is the case body; the result is what `origin/main` at `2b4d30dc` printed.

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

Every row was run for this document.

## 6. Which rule would have prevented each review's finding

| Review and finding | Wrong result without an error? | Rule |
|---|---|---|
| First, 1: one object bound to two slots doubled the status rows | A stored value moved | R3: the run is grouped as `main` groups it |
| First, 2: DAG adjacency returned tuples | No (public type) | Property test: listings equal `main`'s |
| First, 3: a custom operator's key changed after a rebind and recompile | No (addresses moved) | R3: keys fixed at capture |
| Second, 1: saving a blueprint after a rebind rewrote its wire key | A saved value moved | R3: the wire key is read at capture and kept |
| Second, 2: the DAG lost a vertex through `dict.fromkeys` over nodes | Listing lost a node | R2: no node `__eq__` or `__hash__` in the graph layer |
| Third, 1: two raw streams merged before they were named | **Yes** | R1: names first, then comparison |
| Third, 2: a saved blueprint took the wrong representative and repeated an edge | A saved value moved | R3: saved as `main` projects it |
| Third, 3: a node of another instance was looked up by content | No (membership) | R3: an object this graph did not record is not a member (Q5) |
| Fourth: slots of two instances merged; one branch ran on the other source | **Yes** | R3: another graph's compiled key is never this graph's key; R1: the receiving graph names the leaf |
| This document, row 38: a bound root source merged into an unbound slot of the same name | **Yes** | R2: leaves under one name must agree, else refuse |

## 7. Open questions for the developer

**Q1. Is capturing a node or slot of another job (an instance or a loaded job) into a
blueprint supported in 0.4.0?** `main` accepts it into a `Pipeline` as an implicit slot
`<label>:<content digest>` and refuses it into a `PipelineJob` (rows 20 to 28). `main`'s
answers are correct in every row run.
- (a) Accept, exactly as `main`, under R1 and R3.
- (b) Refuse in step 3 for a `Pipeline` too, with `main`'s `PipelineJob` error and remedy
  (pass the source itself, or `node.as_source()`).
- Recommendation: **(b)**. The route is the one where three of four reviews found faults, its
  slot names hold a content digest that step 5 moves and ITL-1700 replaces, and the slot model
  direction (the node label names the slot) is not decided for foreign nodes. Refusing is
  certain and small. Reopen it with ITL-1700.

**Q2. If Q1 is (a): does a bound slot of another instance enter as its slot name or as an
implicit slot of its content?**
- (a) Implicit slot `slot:<content digest>`, as `main` (rows 25 to 27).
- (b) Its own name, `slot`. Two instances would then claim one name with two bindings and
  R2 would refuse them.
- Recommendation: **(a)** for step 3, since no saved byte may move; decide (b) with ITL-1700.

**Q3. An explicit slot and a root source that take the same name (rows 37 and 38).** `main`
records two slots under one name and saves a different node count than its graph holds. The
head merges them; in a job the bound branch then reads zero rows.
- (a) Refuse at capture, naming the slot and both leaves.
- (b) One slot, when both are unbound and have one schema (a blueprint only).
- Recommendation: **(a)**. `main` is inconsistent here, so no behavior is kept by accepting.

**Q4. One source object on two slots (rows 6 and 7).** `main` accepts it, runs one branch,
and the other branch reads zero rows after a successful run (ITL-1442). D31 keeps `main`'s
behavior until step 6.
- (a) Keep `main` exactly (D31); step 6 makes both branches run.
- (b) Refuse in step 3 until step 6.
- Recommendation: **(a)**, as D31 decided, with the empty read recorded as a known `main`
  defect closed by step 6. Choose (b) if a silent empty branch is not acceptable for 0.4.0.

**Q5. Is an object recorded by another graph a member of this graph (row 42)?** `main`:
no, and adjacency raises `KeyError`. The head after the third review: yes, by graph key.
- (a) `main`'s answer: membership and lookups use this graph's own records only.
- (b) The head's answer: an equal graph key is a member.
- Recommendation: **(a)**. It follows R3 and moves no public answer.

**Q6. The most recent explicit label (section 2.2 of the three-chain document) changes saved
labels in rows 4, 11, 12, 23 and 41.** The brief allows only the BL16 numbering to move.
- (a) Allow both label rules to change saved labels in step 3.
- (b) Keep `main`'s label choice (the smallest label) in saved files until step 4.
- Recommendation: **(a)**. The rule is decided, and changing labels now is cheaper than
  writing it twice.

## 8. Test plan

One test per row, in `tests/test_pipeline/test_capture_boundary.py`, through the public API,
each asserting the slot names, the graph keys (equal or different as the "Same node" column
says), the rows after a run where the graph runs, the saved bytes against a file frozen from
`main` at `2b4d30dc` (labels excepted per Q6), or the refusal's error type and the names it
gives:

`test_r01_step_inside_graph`, `test_r02_own_node_later_capture`, `test_r03_root_once`,
`test_r04_same_object_same_pod`, `test_r05_same_object_two_pods`,
`test_r06_one_object_two_slots_bind`, `test_r07_one_object_two_slots_capture`,
`test_r08_equal_content_objects_refused`, `test_r09_one_name_other_keys_refused`,
`test_r10_prebuilt_once`, `test_r11_prebuilt_same_object_twice`,
`test_r12_prebuilt_equal_builds`, `test_r13_prebuilt_other_content`,
`test_r14_prebuilt_and_its_root`, `test_r15_prebuilt_over_own_slot_refused`,
`test_r16_raw_without_system_tags_refused`, `test_r17_raw_once`,
`test_r18_raw_two_distinct` (job and blueprint), `test_r19_raw_two_equal`,
`test_r20_other_job_into_job_refused`, `test_r21_other_job_bound_node`,
`test_r22_other_job_unbound_node`, `test_r23_instances_same_binding`,
`test_r24_instances_other_binding`, `test_r25_other_job_bound_slot`,
`test_r26_other_job_unbound_slot`, `test_r27_instance_slots_other_binding`,
`test_r28_loaded_job_node`, `test_r29_derived_source`,
`test_r30_two_derived_objects_refused`, `test_r31_loaded_derived_source_refused`,
`test_r32_cached_source`, `test_r33_cached_and_wrapped_refused`,
`test_r34_slot_name_same_leaf`, `test_r35_slot_name_other_leaf`,
`test_r36_slot_name_other_schema_refused`, `test_r37_slot_and_root_name_blueprint`,
`test_r38_slot_and_root_name_job`, `test_r39_slot_name_equals_step_label`,
`test_r40_merge_join_repeated_input`, `test_r41_most_recent_label`,
`test_r42_foreign_object_lookup`.

Rows 21 to 28 test the refusal if Q1 is (b), and `main`'s result if it is (a). Each row runs
sync and async where the graph runs. Before rows 21 to 28 are refused, the implementation
lists every test on `main` that captures another job's node into a blueprint.

Property tests:

- `test_graph_layer_uses_no_node_equality`: replace `__eq__` and `__hash__` of `StreamBase`,
  `SourceNodeBase` and `PodInvocation` with functions that raise, except inside the one
  `main`-compatible projection used for saving and the run URI. Run every row's case through
  capture, compile, bind, run, save, load and `clear_cache`.
- `test_public_listings_equal_main`: for every accepted row, `job.nodes_by_label`,
  `dag.nodes()`, `dag.edges()`, adjacency, `source_pods` and the saved file equal those of
  the frozen `main` output, compared as sets of labels and slot names (order is not a result).
- `test_keys_fixed_at_capture`: for rows 3, 6, 21 and a custom operator, the graph keys and
  wire keys are equal before and after a bind, a rebind and a recompile.
- `test_names_before_comparison`: for every pair of rows that `main` keeps apart, the receiving
  graph's slot names differ before any key is computed.

## 9. What steps 4 and 6 change

**Step 4** (saved files carry the new hashes). The "Saved" column changes for every accepted
row: the wire key becomes the graph key, and a saved slot records its name and its source
identity. The slot names and the "Same node" column do not change. Implicit names still
follow D43.

**Step 5** (the switch). Content digests move, so every implicit name `<label>:<digest>`
(rows 10 to 14, 17 to 19, and 21 to 28 if Q1 is (a)) changes. ITL-1700 decides
content-independent names before then or with it.

**Step 6** (lift the two-slot refusals).
- Rows 6 and 7: both branches run; equal-content nodes write if missing (DQ1). Q4's defect
  closes.
- Rows 8, 30 and 33: two equal objects under one slot name refer to one slot and are
  accepted (section 6 of the three-chain document). Under differently named slots, two
  equal objects are accepted as two slots.
- Row 9 stays refused while the two readings take one slot name (ITL-1506).
- Row 15 (a prebuilt stream over the job's own slot) stays refused until capture can match
  the slot (ITL-1470, ITL-1387).
