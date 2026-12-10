# Ephemeral function results: one switch per function (ITL-2184)

**Date:** 2026-12-09
**Issue:** ITL-2184 (part of ITL-2183)
**Status:** Approved. Developer decision ITL-2184-SWITCH, 2026-12-10: "Q1 = A (keyword
ephemeral=True where the step is recorded, beside label, same in a job and a blueprint
Pipeline); Q2 = REFUSE ephemeral=True outside a recording context; Q3 = REFUSE a saved
function node without the ephemeral key." Implemented in PR 745; "As implemented" below
records where the implementation is more specific than the proposal.

## Why

Ephemeral function results are the intended way to hold a bulky intermediate for one session
(developer decision EPHEMERAL-USABLE, 2026-12-10): the result is computed and handed downstream,
its pipeline row is stored as usual, and the result itself lives only in a database that does not
outlive the session. Today that takes two calls in two places, neither documented for users:

```python
job.apply_node_config(NodeConfig(is_result_ephemeral=True))  # every function node of the job
job.set_ephemeral_database(InMemoryArrowDatabase())          # forget this and run() raises
```

What is wrong with it:

1. **Two places.** The flag is on the node (`NodeConfig.is_result_ephemeral`), the database on the
   job (`set_ephemeral_database`). Neither works without the other.
2. **All or nothing, unless you reach into nodes.** `apply_node_config` sets the config of every
   function node of the job. Making one node ephemeral means `job.nodes["x"].node_config = ...`.
3. **No default database.** An ephemeral node without a database raises `RuntimeError` when its
   first row is processed (`FunctionJobNode._process_data_internal` and its async twin), after
   other nodes may already have run and written.
4. **The flag is not saved.** `PipelineJob.save` writes no node config, and a loaded node gets a
   fresh `NodeConfig()` (`function_node.py`, `from_descriptor`): a reloaded job silently stores
   every result persistently.
5. **No user documentation.** The concepts pages never mention it.

## What stays as it is

- What "ephemeral" does at run time: a new result is written to the ephemeral result database
  only; the pipeline row is written to the job's database as usual, with `__is_ephemeral` true;
  a persistent result for the same input is still served first (the ITL-1503 stopgap,
  `_persistent_result_in_ephemeral_mode`); a downstream node handed an `EmptyData` placeholder
  for a result that is gone looks its own result up by input hash
  (`_empty_data_cache_hit`), and raises `EphemeralResultMissingError` when it has none.
  A function pod that declares its own result database (`function_pod(result_database=db)` or
  `pod_cache_database=db`) would still write the step's results there, so such a step cannot be
  ephemeral (developer decision ITL-2184-FUNCTION-DB, 2026-12-10: refuse; see the refusal
  table). Revisiting the refusal is ITL-2192. The defects listed on ITL-2183 (ITL-1199, ITL-923, ITL-814,
  ITL-1541, ITL-1514, ITL-1475) have their own issues and are not touched here.
- Operator nodes: not concerned (ITL-509). Side-effect pods: not concerned (they keep no result
  table; ITL-1147 made `set_ephemeral_database` skip them).
- `set_ephemeral_database(db)` stays the way to choose a database other than the default.

## The switch: three options

All three give the same run-time behaviour, the same default database, the same refusal points
and the same saved form (sections below). They differ only in where the user writes it.

### Option A (recommended): a keyword where the function enters the pipeline

The flag is an argument of the call that records the step, next to `label`:

```python
job = PipelineJob(name="workshop", database=database)
with job:
    frames = load_frames.pod(sessions, label="frames", ephemeral=True)   # bulky, one session
    filtered = bandpass.pod(frames, label="filtered", ephemeral=True)    # bulky, one session
    summary.pod(filtered, label="summary")                               # kept
job.run()
```

- Accepted by `FunctionPod.__call__` and `process` (and the fall-through and wrapper pods that
  forward them), with the same meaning in `with job:` and in `with pipeline:`; a job made from a
  blueprint takes the blueprint's flags.
- The tracker records it with the invocation, and compilation gives it to the graph node and the
  job node (`FunctionJobNode.ephemeral`, read-only).
- Outside a recording context (a pod applied to a stream directly) nothing is stored anyway:
  `ephemeral=True` there is refused (`ValueError`, "ephemeral applies to a step recorded in a
  job or pipeline"), so a flag is never silently ignored. (If the developer prefers, it can be
  accepted and ignored instead; the recommendation follows "when in doubt, refuse".)
- Why recommended: the decision is about one step and is made where that step is written, in
  one place, with no label lookup and no second call; it reads like `label`, which already
  rides on the same call; it works unchanged for blueprints.
- Cost: one more keyword on the pod call path (`__call__`, `process`, the tracker's record
  method), which is a public signature.

### Option B: a property of the job node, set after recording (not chosen)

```python
with job:
    frames = load_frames.pod(sessions, label="frames")
    filtered = bandpass.pod(frames, label="filtered")
    summary.pod(filtered, label="summary")
job.frames.ephemeral = True
job.filtered.ephemeral = True
job.run()
```

- A settable `FunctionJobNode.ephemeral`; setting it on any other node kind raises.
- Pro: no change to the pod call. Con: two steps per node, and a label lookup; a blueprint
  (`Pipeline`) has no job nodes, so it needs its own setter (`pipeline.nodes["x"].ephemeral`)
  or cannot carry the flag at all; easy to set after a run has already stored results
  persistently.

### Option C: a set of labels given to the job

```python
job = PipelineJob(name="workshop", database=database, ephemeral={"frames", "filtered"})
```

- Validated at compile: an unknown label, or a label of a non-function node, is refused.
- Pro: all storage choices of a job in one constructor call, next to `database`. Con: the
  choice is made far from the step it is about; a renamed label breaks it; labels must exist
  before the job compiles; a blueprint needs the same argument again.

## Default ephemeral database

- When a job compiles and at least one function node is ephemeral and no ephemeral database
  was given, the job creates one `InMemoryArrowDatabase` for itself and attaches it to every
  function node (as `set_ephemeral_database` does today). It lives as long as the job object:
  that is the "session".
- `job.set_ephemeral_database(db)` replaces it (before or after compile; checked by
  `require_storable_results` as today, every node before any change).
- `job.set_ephemeral_database(None)` is refused while any node is ephemeral (`ValueError`
  naming the ephemeral nodes): detaching would bring back the mid-run failure. With no
  ephemeral node it stays allowed (a no-op in practice).
- The ephemeral database is never saved, given or default. Its lifetime is the job object's
  only for the default: a database given with `set_ephemeral_database` (a Delta table, say)
  lives as long as its owner keeps it, and the job deletes nothing from it. A loaded job gets a fresh default
  (a new session); a user who wants another calls `set_ephemeral_database` after loading.

## Refusal points: when the job is built or compiled, never mid-run

| Misconfiguration | Where it is refused |
|---|---|
| `ephemeral=True` on a function pod whose function takes the invocation context (`ctx_arg`): its results key delivered actions, and losing them would deliver again in a later session | at the call (recording), `ValueError` |
| `ephemeral=True` outside a recording context (option A only) | at the call, `ValueError` |
| `ephemeral=True` on a function pod that declares its own result database (`result_database=` or `pod_cache_database=`, or a `CachedFunctionPod`): it would store the results ephemeral promises not to keep (decision ITL-2184-FUNCTION-DB) | at the call (recording), `ValueError` naming both remedies; and when a node is built (compile, load) |
| One step recorded twice in a pipeline (one node hash) with different flags | at the second recording, `ValueError` naming the label (a node hash names one node, so the two cannot both hold) |
| An ephemeral database that cannot store a node's result table (ITL-1162) | `set_ephemeral_database`, or compile for the default (cannot happen for `InMemoryArrowDatabase`, checked anyway) |
| `set_ephemeral_database(None)` with an ephemeral node | at the call |

The two `RuntimeError("... has is_result_ephemeral=True but no ephemeral database ...")`
branches in `FunctionJobNode` become unreachable from the public API: the compile step
guarantees a database. (As implemented: a node built by hand makes its own database, so they
are gone; see below.)

## Identity: the flag moves nothing

The flag enters no hash, identity or stored path: not the pod's `uri`, the node's
`content_hash`, `pipeline_hash` or `node_hash`, the pipeline table's or result table's path, a
source-info token, a record id, an entry or instance id. It decides only which result database a
new result is written to. (The pipeline row's `__is_ephemeral` column is a stored value, as
today; it is written whatever the flag's place.) A test builds the same pipeline with and without
the flag, on several pods in more than one order, and compares every hash, every node's stored
paths and the golden-relevant identities. No golden value can move: the flag is not read by any
hash path. The one exception is the saved document: the flag is written into it, so its
`pipeline_document_v1` hash differs, and a repository publication with only the flag changed is
a new version with the same `job_hash` (ITL-2168's rule: a distinct saved document is a
distinct version). A test pins it.

## Saved form

A function node's descriptor in the saved pipeline (`pipeline/graph.py`, the `FunctionNode`
case, used by both `Pipeline.save` and `PipelineJob.save`) gains one key:

```json
{"node_type": "function", "label": "frames", "...": "...", "ephemeral": true}
```

- Written for every function node, `true` or `false`, so a saved file states it explicitly.
- Read back by `Pipeline.load` and `PipelineJob.load` (full and read-only) onto the node. A
  function node descriptor without the key is refused on load (`ValueError` naming the node):
  pre-0.4.0, no compatibility reading (CLAUDE.md "Backward compatibility"); the saved-file
  fixtures in `tests/` are updated.
- Not in the node's identity fields, so a saved job's hashes are unchanged.
- A read-only loaded node (no function pod) keeps its flag; it never computes, so the flag only
  says how its stored rows were written.

## The existing `NodeConfig`

`NodeConfig` has one field, `is_result_ephemeral`. With the flag on the node it has no other use,
so it is removed, with no alias (pre-0.4.0, greenfield):

- `orcapod.types.NodeConfig` and its `merge`; the `NodeConfig` entry in `docs/api/types.md`.
- `PipelineJob.apply_node_config` and `FunctionJobNode.node_config` (property and setter), and
  their members in `protocols/node_protocols.py`.
- Every test that used them is rewritten on the new switch (about 25 test files, listed by
  `grep -rl "NodeConfig\|apply_node_config" tests`).

`PodConfig` (per-pod concurrency, saved in the pod's `function_config`) is unrelated and stays.

## Documentation (phase 2)

- Concepts page `docs/concepts/ephemeral-results.md`: what ephemeral means (pipeline row kept,
  result held for the session); what a later session sees (rows recorded as ephemeral whose
  result is gone; in a full run the ephemeral step computes them again, and a load-only run,
  which computes nothing, loads nothing for them; a downstream node handed a placeholder for
  a result that is gone (a stored view's rows) serves its own stored result by input hash, and
  raises `EphemeralResultMissingError` when it has none); when to use it (bulky intermediates whose downstream results are what
  you keep) and when not (anything expensive to recompute, anything you will inspect later,
  context-taking functions); the default database and `set_ephemeral_database`.
- A short how-to on the workshop dataset (`docs/tutorial/`, `from workshop_data import
  make_dataset`), every sample run by the docs sample test.
- API reference entries (`docs/api/`) for the new keyword or property and
  `set_ephemeral_database`.
- A changelog fragment `changelog.d/ITL-2184.md` (Breaking: `NodeConfig` and
  `apply_node_config` removed; Added: the switch, the default database, the saved flag).

## Tests (phase 2)

Sync and async orchestrators; several pods (two ephemeral, one persistent) in more than one
order of recording and of flags; a saved and reloaded job (full and read-only) keeps every flag;
switching flags moves no hash or path; each refusal above at its point and never mid-run; the
default database is created only when needed and replaced by `set_ephemeral_database`; a second
`PipelineJob` object over the same database is a later session (ephemeral results gone, pipeline
rows present).

## Open questions for the developer

1. Option A, B or C (A recommended).
2. Option A: refuse `ephemeral=True` outside a recording context (recommended), or accept and
   ignore it?
3. Refuse a saved function node without the `ephemeral` key (recommended, pre-0.4.0), or read it
   as `false`?

## As implemented

- The answers are the recommended ones: option A, refusal outside a recording context,
  refusal of a saved function node without the key.
- A `FunctionJobNode` built with `ephemeral=True` and no ephemeral database makes its own
  `InMemoryArrowDatabase`, so a node built by hand also always has one; the job replaces it
  with its shared default when it compiles (`PipelineJob._attach_ephemeral_database`, also
  run after a load). The mid-run `RuntimeError` for a missing database is removed; the one
  left is for a read-only node, loaded without its function pod, asked to compute.
- `set_ephemeral_database(None)` is refused on a job with an ephemeral node and on an
  ephemeral node itself.
- The context-taking refusal and the own-result-database refusal are one helper,
  `function_pod.require_ephemeral_allowed`, used by every pod's call and `process` and by
  `FunctionNodeBase.__init__` (so a hand-built, compiled or loaded node is refused too); the
  recording check is `require_ephemeral_recorded`.
- A stored-result source's node descriptor (`pipeline/stored_source.py`) carries the flag too,
  and refuses a descriptor without it.
