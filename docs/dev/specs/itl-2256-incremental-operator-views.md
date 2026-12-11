# ITL-2256: operator views over stored results

Status: part (b), the join key pushdown, is implemented in the PR that adds this file.
Part (a), incremental update of an operator view, is a design for review: no code.

Related: ITL-2242 (`cols(...).is_in`, exact membership in a set of key tuples), ITL-2236
(saved operator outputs replace the cache modes; spec under review in PR 761,
`docs/dev/specs/itl-2236-saved-operator-outputs.md`), ITL-1564 (a job node's stored results
as a source), ITL-1798 (a source node read with fewer columns), ITL-1219 (restrictions and
operator caches).

## The problem

A per-unit view is an operator over a node's stored results: typically
`results.join(units)`, where `results` holds a function's results for some units (a job
node, or another job's `node.stored_source()`) and `units` is a large keyed table. Two costs
grow with the full data, not with the work asked for:

1. The join reads every row of the large table, although only the rows whose join keys
   `results` holds can be matched. (b) removes this.
2. Every run rebuilds the view over all stored results, although only results recorded since
   the last run are new. Every subset run repeats it. (a) designs the removal.

## (b) Join key pushdown (implemented)

### What a job does

The orchestrators decide, from the run's graph, the classes and the declared types alone
(`pipeline/key_demand.py`, beside `column_demand.py` of ITL-1798), which source nodes are read
after their join's other input is complete, restricted to that input's key tuples:

- the node is a `SourceJobNode` the run does not hold, whose bound source supports the
  restriction (`SpiralDBTableSource` with `max_rows=None`, no `limit`, and record IDs
  that include the table's primary key and need no extra validation);
- its one successor is a job operator node of exactly `Join`, with two inputs; the other input
  does not depend on the node and is not itself such a node (neither would be read first);
- the two inputs share at least one tag column, each of a type SpiralDB matches exactly as the
  join does (`exact_key_type`: an integer, a string, a binary, a boolean, `date32`,
  `timestamp[us]`). Floats are never pushed (the join matches `0.0` with `-0.0`, SpiralDB
  by bits), nor a logical, list or struct type.

When the other input is complete, `key_tuples` decides: at most `MAX_KEY_ROWS` (65,536) rows
and `MAX_KEY_TUPLES` (256) distinct tuples without a null (a null key matches nothing),
each column of the source's type. The source node then reads
`snapshot.restricted_to_keys(columns, tuples)`, a new required `SourceProtocol` member
(`RootSource` answers `None`; `SpiralDBTableSource` answers a private copy of its pinned
snapshot with `where(cols(...).is_in(tuples))`, combined with the source's own condition).
The original scan stays in use when the source has a row cap. The narrow scan cannot tell
whether the original read would have exceeded `max_rows`. It also stays in use when the
threshold is exceeded, the key set is empty, a key value cannot be converted for a
restriction (such as a date outside Python's range), or the source refuses the restriction.

- Sync (`SyncPipelineOrchestrator`): the source node is skipped in topological order and
  executed at its join's turn (`_execute_restricted`); the join gets the restricted stream
  (`join_edges`), the run's outputs the node's own output.
- Async (`AsyncPipelineOrchestrator`): the other input's edge to the join passes through a tee
  (`_tee_key_tuples`) that holds its rows until the input ends (or passes `MAX_KEY_ROWS`, when
  it resolves "read whole" and passes the rows on as they come), resolves the key tuples, then
  sends the rows on. The source task awaits that decision (`_restricted_source_execution`).
  The join never waits behind the source's read for a row the tee holds, so no cycle forms.
  The source node stays outside the record-batch region (`_batch_region(excluded=...)`).
- The node's own output (the run's result, a later read of it) is still its whole read, made
  from the same snapshot when first read (`whole_on_read`, `WholeRead` with an unknown row
  count): only the join's edge holds the restricted rows.

### What it changes and what it does not

The join's rows, record ids, system tags, source info tokens, content and pipeline hashes and
stored rows equal those of the whole read: the restricted copy reads rows of the same table at
the same version, named by their key columns (a SpiralDB source never names rows by
position), and no row the join could match is left out. The restriction is in no hash, saved
job, source `condition`, `RunSummary` or conflict check: it is attached only to a private copy
that is read once and closed (developer decision, 2026-12-11).

The order of the join's rows can differ: Polars' inner join picks its build side by size, so
with a narrower right side the same rows come out in another order. A join promises no row
order (developer decision, 2026-12-11). Tests sort the rows before comparing them.

`SyncPipelineOrchestrator(join_key_pushdown=False)` and
`AsyncPipelineOrchestrator(join_key_pushdown=False)` turn it off (documented in
`docs/concepts/sources.md`), to rule it out when diagnosing.

A scan over many key ranges can return one small batch per range. The restricted copy
coalesces these batches before constructing record IDs and provenance, then emits batches
of up to `batch_rows` rows. Other reads keep the scan's batches.

### Measurement

`docs/dev/scripts/itl_2256_join_key_pushdown.py`, against the disk-backed pyspiral fake (no
service: the times are Orcapod's side of the read plus the fake's own scan; the service's
pruning saves transfer that the fake does not model). One `job.run()` of
`score.pod(small).join(big)`, the function's results stored first, wall time in seconds; rows
read is what the scan handed over. Key `(group, unit, t)`, `pairs` distinct `(group, unit)`
tuples, every count pushed (no threshold) to show the curve.

| Key tuples | Rows read, off | Rows read, forced on | Sync off (s) | Sync forced on (s) | Async off (s) | Async forced on (s) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 500,000 | 50 | 0.36 | 0.26 | 13.52 | 0.28 |
| 16 | 500,000 | 800 | 0.33 | 0.23 | 12.19 | 0.43 |
| 256 | 500,000 | 12,800 | 0.30 | 0.26 | 14.86 | 3.30 |
| 1,024 | 500,000 | 51,200 | 0.32 | 0.34 | 26.22 | 13.56 |

The sync scan was faster at 256 tuples and slower at 1,024, so both orchestrators use the
conservative 256-tuple cap. Above the cap, the source uses its original scan after the
key-count check. With the production cap enabled, the sync run at 256 tuples read 12,800
rows in 0.26 s (500,000 in 0.28 s with pushdown disabled). At 1,024 tuples, both runs read
500,000 rows (0.31 s enabled and 0.32 s disabled). The measurements cover one synthetic key
distribution and the fake SDK. Timing depends on the table size, key distribution and backend.
A live SpiralDB measurement would need a provisioned throwaway table, as described in
`tests/test_databases/test_spiraldb_key_ranges_live.py`.

### Follow-ups (not in this PR)

- Joins of three or more inputs, a source with several successors (the union of their key
  tuples), and wrapped sources (`CachedSource` over a SpiralDB table).
- A threshold relative to the table's size (needs a cheap row count from the service).

## (a) Incremental update of an operator view (design)

### What "new since the last run" is

The view's input that grows is a node's stored results (a function node's pipeline table,
read through `node.stored_source()` or as the job node itself). A run of that node adds rows for
new inputs and, for an input computed again, a newer record of the same lineage. The
`DerivedSource` serves the most recent readable record per lineage (ITL-1564). So, between two
runs of the view, the input changes by:

- **insertions**: lineages not served before;
- **replacements**: a lineage served before with another record (other result id, so other
  source info tokens, so another instance id);
- **removals**: none today (nothing deletes a stored result), but a restriction of the input
  (a subset run) serves fewer lineages.

An incremental update must handle all three, and the first two are the common case.

### Definition: equal to a full rebuild

A view updated incrementally must give exactly the rows a full rebuild gives over the
current input, as a set: values, record ids, system tags, source info tokens, and the stored
rows of its saved output (ITL-2236 `save_outputs`). Row order is not a result.

So an incremental update is never "the old output plus new rows": it is "for each row of the
current input, the output rows it contributes, taken from what was saved when that row was
already seen, computed otherwise". A row seen before but no longer in the input (replaced or
outside a subset) contributes nothing, because the output is selected by the current input's
rows, never replayed from everything saved.

This is ITL-2236's reuse model (`reuse_saved_outputs`): a saved output row is found by a
certain key of the input it came from. (a) adds no second mechanism; it states for which
operators the key is certain and what the key must cover, including the matched operators
ITL-2236 leaves out "for now".

### Which operators allow it

| Operator kind | Incremental? | Key of a reused output row | Why |
|---|---|---|---|
| Row-local (`ROW_BY_ROW`: selects, drops, maps, `AddTags`, `DropNulls`, `Index`, `Pick`, `Explode`; `Filter` and `TagBy` once declared) | Yes | the input row's instance id (ITL-2236 4.1) | each output row is a function of one input row and the operator's configuration (in the table path) |
| `Join`, `MergeJoin`, `SemiJoin`, `Rejoin`, with **one** varying input and every other input unchanged | Yes | the varying input row's instance id, plus the identity of every unchanged input's read (below) | an output row is a function of one row of each input; with the others fixed, the rows contributed by a varying row are fixed |
| The same with two or more varying inputs | No (full rebuild) | none | `(A ∪ ΔA) ⋈ (B ∪ ΔB)` needs `A ⋈ ΔB` and `ΔA ⋈ ΔB` as well, and finding which saved rows survive is a join over system tags, about as costly as the join (ITL-2236 4.3) |
| `GroupBy` | Per group, later | the group key plus the digest of the group's members' instance ids | a group's output (lists, folded record ids) depends on all its members, so a group touched by the delta is recomputed whole; groups not touched are reused. Recomputing a group needs its members, which a key-restricted read of the stored results gives (the same `restricted_to_keys` as (b)) |
| `Batch` | No | none | batch boundaries follow input order: one new row moves every later boundary |
| `PolarsFilter`, user operators | No | none | nothing proves an output row local (ITL-2236 1.4) |

### The unchanged inputs of a matched operator

For a join with one varying input `A` (the stored results) and a fixed input `B` (the unit
table), a saved output row may be reused for an input row of `A` only if `B` reads exactly
what it read when the row was saved. The key therefore covers:

- the varying row's instance id (as for a row-local operator);
- for each fixed input, its **read identity**: its content hash (the source address and
  schema), its restriction (the source's `condition` and `row_limit`, which a content hash
  leaves out on purpose), and its version: a SpiralDB source's pinned version, which moves
  whenever the table is written. A fixed input that has no version (a source whose
  `pinned_snapshot` is `None`, an operator's output) makes the operator not incremental.

A new version of `B` invalidates every saved row (full rebuild). Narrower rules (`B` grew only
by rows whose keys `A` does not hold) need a diff of `B` between versions, which SpiralDB does
not offer as a read; out of scope.

Which input varies is decided by the graph, not by rows: the input that is a job node's stored
results (or a `DerivedSource` over one) varies; a root source with a pinned version is fixed.
A join of two such stored inputs is not incremental.

### Cost, with (b)

For a join with one varying input, the delta run computes `ΔA ⋈ B` for the rows of `A` not
seen, and reuses the rest. With (b), the read of `B` is restricted to `ΔA`'s key tuples, so the
run's cost follows the delta, not the table. Without (b), the delta run still reads `B`
whole, which is the larger cost in the per-unit view: (b) is the prerequisite that makes (a)
pay.

### Relation to ITL-2236

- (a) uses ITL-2236's interface (`save_outputs`, `reuse_saved_outputs`), its stored layout
  (phase 2, `odb_v5`: the reuse columns), its row-local key and its selection of a job's own
  rows by node hash and node content hash (ITL-2237).
- (a) extends ITL-2236's "matched operators: no reuse for now" with one certain case, one
  varying input, whose key adds the fixed inputs' read identity. That needs one more column
  (the labelled digest of the fixed inputs' read identities, `operator_fixed_inputs_v1`) in
  `odb_v5`, decided with ITL-2236 phase 2, and the same hash-site inventory entry.
- `GroupBy` per group would extend ITL-2236's whole-set key (one digest of the whole input)
  to one digest per group; a separate decision after ITL-2236 phase 2.

### How it is proven equal to a full rebuild

- A differential test per incremental operator kind, on the sync and the async path: a
  sequence of runs, each adding, replacing (recompute a lineage) or restricting (a subset run)
  input rows in random order, and after each run the incremental view equals a full rebuild
  as a set (rows, record ids, system tags, source info tokens, stored rows), with two or more
  tag and data columns in several orders (CLAUDE.md, "Testing conventions").
- A switch that forces a full rebuild (as `join_key_pushdown=False` does for (b)), so a user
  can rule the reuse out.
- For a join, a test that a new version of the fixed input invalidates every saved row.

### Open questions, with recommendations

1. **Opt-in or automatic?** Recommendation: opt-in, through ITL-2236's `reuse_saved_outputs`,
   as ITL-2236 recommends for row-local operators: the lookup costs a hash per input row,
   more than recomputing a cheap operator.
2. **Join reuse in ITL-2236 phase 2 or after?** Recommendation: after phase 2 lands, as its
   own issue, since it adds a column and a hash site to `odb_v5` and phase 2 is not decided.
3. **GroupBy per group?** Recommendation: defer until a per-unit `GroupBy` view is measured
   to need it; a full rebuild of a `GroupBy` over stored results is bounded by the results,
   not by the large table.
