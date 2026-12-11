# ITL-2236: saved operator outputs replace the operator cache modes

Status: spec for developer review. No implementation. Whether it lands before 0.4.0 is
undecided: it changes a public interface (`CacheMode`) and, in its second phase, a stored
layout. ITL-2237 (store the node hash on every pipeline-table and operator-output row; urgent,
next release candidate) lands first and takes `odb_v4` (and `pdb_v3`); this spec's phase 2
takes the next operator-output layout, `odb_v5`.

Related: ITL-2237 (the node hash on stored rows; `odb_v4`, `pdb_v3`), ITL-1219 (restrictions
and operator caches), ITL-2067 (publishing operator
outputs), ITL-509 (ephemeral operator results), ITL-2207 (an operator loses `CacheMode.LOG`
across an interrupted recompile), ITL-2210 (the interruption mark, PR 756), ITL-2234 and
ITL-2235 (routing and union specs, PRs 759 and 760).

## In one paragraph

An operator job node today has three cache modes: `OFF` (store nothing), `LOG` (store each
run's output, always recompute) and `REPLAY` (do not compute: emit every row ever logged under
the node's key). `REPLAY` cannot be right when the inputs differ from what was logged, which is
why a caching operator over a restricted source is refused (`TODO(ITL-1219)`). The developer
decided (2026-12-11) to separate two goals and drop `LOG` and `REPLAY`:

1. **Saving** an operator's output as a record (readable through `as_source()`, publishable,
   traceable), with no claim that it will be reused. Every operator supports it.
2. **Reusing** saved output only where the key is certain. Row-local operators, opt-in, keyed
   by each input row's **instance id**. Whole-set operators (`Batch`, `GroupBy`), only when
   the entire input is exactly what was saved, keyed by a labelled digest of the inputs'
   instance ids. Matched operators (`Join`, `SemiJoin`, `MergeJoin`, `Rejoin`): no reuse for
   now.

This spec defines the replacement interface (`save_outputs`, `reuse_saved_outputs`), the
stored layout (`odb_v5`, phase 2 only, after ITL-2237's `odb_v4`), the two reuse keys, the
interaction with restrictions, stale-table accounting, what happens to saved jobs and stored tables of the old modes, the
sync and async paths, the provisional status of each part, and the migration of every
`CacheMode` use. It recommends landing it in two phases (section 11): phase 1 (interface
only, no layout change) is small enough to consider before 0.4.0. Phase 2 (reuse and
`odb_v5`) comes after.

## 1. What exists today (survey)

### 1.1 The enum and its uses in `src/`

| Location | What it does |
|---|---|
| `types/__init__.py:493` | `class CacheMode(Enum)`: `OFF`, `LOG`, `REPLAY`; exported at `types/__init__.py:57`; documented by `docs/api/types.md:83` |
| `core/nodes/operator_node.py:450` | `OperatorNodeBase.cache_mode`: always `OFF` for a node outside a job |
| `core/nodes/operator_node.py:469` | the `upstreams` setter refuses a caching node over a restricted source |
| `core/nodes/operator_node.py:1041`, `:1059`, `:1068` | `OperatorJobNode.__init__(..., cache_mode=OFF)`, passed to `attach_databases` |
| `core/nodes/operator_node.py:1074` | `OperatorJobNode.cache_mode` property |
| `core/nodes/operator_node.py:1126`, `:1143` | `require_storable_tables(db, cache_mode)`: checks storage only when not `OFF` |
| `core/nodes/operator_node.py:1173`-`:1207` | `attach_databases(db, cache_mode)`: the one public way to set a mode; refuses over a restriction (`:1193`) |
| `core/nodes/operator_node.py:1281`-`:1285` | `from_descriptor` reads `descriptor["cache_mode"]` (default `"off"`), and **silently** falls back to `OFF` for an unknown value |
| `core/nodes/operator_node.py:1301`, `:1359`, `:1385` | full-mode attach; read-only state; `LoadStatus.READ_ONLY` only when not `OFF` |
| `core/nodes/operator_node.py:1893` | `_load_cached_stream_from_db`: returns rows only in `REPLAY` |
| `core/nodes/operator_node.py:1959`, `:2059` | `execute`: refusal over a restriction; stores in `LOG` (not load-only) |
| `core/nodes/operator_node.py:2093` | `_compute_and_store`: stores unless `OFF` |
| `core/nodes/operator_node.py:2219`-`:2237` | `run()`: `REPLAY` replays, `LOG` stores and commits |
| `core/nodes/operator_node.py:2598`, `:2615`, `:2645` | `async_execute` (row channels): refusal, replay, `LOG` data-context check and store |
| `core/nodes/operator_node.py:2781`, `:2798`, `:2808`, `:2855` | `async_execute_batches` (record-batch region): refusal, `_replay_batches`, `LOG` store |
| `pipeline/restrictions.py:23`, `:253`-`:297`, `:331` | `refuse_restricted_operator_cache(s)` (`TODO(ITL-1219)`) |
| `pipeline/job.py:672` | `_operator_node_from_recording` carries `_cache_mode` to a recompiled kept node (the ITL-2207 path) |
| `pipeline/job.py:1437`, `:1534` | storage checks and database installation pass `node.cache_mode` |
| `pipeline/job.py:1946`, `:2690` | docstring (`OFF` is "the only mode a job sets") and the flush-failure note naming `LOG` |
| `pipeline/stored_source.py:457`, `:555` | a stored-source descriptor writes and carries `cache_mode` |

### 1.2 How a mode is set and saved today

- A job never sets a mode itself. A user sets one after compiling:
  `job.nodes["joined"].attach_databases(pipeline_database=db.at(*job.name), cache_mode=CacheMode.LOG)`.
- **A saved job file does not record the mode.** `Pipeline._saved_node_descriptors`
  (`pipeline/graph.py:315`-`:338`) writes an operator node's inputs, `operator_config` and
  `table_scope`, and no `cache_mode`; `PipelineJob.load` builds the node from that descriptor
  (`pipeline/job.py:4220`) with `databases={}`, so every loaded operator node is `OFF` until
  the user attaches again. The only saved text holding `cache_mode` is a stored-source
  descriptor (`pipeline/stored_source.py:457`), written for a job node used as a source, and
  any hand-written file.
- ITL-2207: a kept operator lost its `LOG` across an interrupted recompile. PR 756 (ITL-2210)
  resolves it by making an interrupted job refuse every operation until rebuilt; the carry at
  `pipeline/job.py:672` remains the normal-recompile path.

### 1.3 The stored table (`odb_v3` today; `odb_v4` after ITL-2237)

Path `node_identity_path + ("odb_v3",)` (`core/nodes/operator_node.py:1022`). Columns: the
row key `_record_hash` (hash of the whole output row with `__node_content_hash`), the output's
user tags, data, system tags and source info tokens, `__node_content_hash`, `__data_context`,
and, outside the key, `__pipeline_entry_id` (the **output** row's entry id) and
`__recorded_at` (`_STORED_ONLY_COLUMNS`, `operator_node.py:123`). Nothing links an output row
to the input rows it came from, so no lookup by input is possible today: `REPLAY` can only
emit everything stored under the node's key.

ITL-2237 moves this table to `odb_v4`: every row also stores the node hash (`__node_hash`),
and that column enters the whole-row key `_record_hash` (beside `__node_content_hash`).
ITL-2237's stored views select a job's own rows by node hash and node content hash. This spec
starts from that layout: phase 1 changes nothing in it, and phase 2 (section 5) adds its
columns to `odb_v4`'s, as `odb_v5`.

### 1.4 The operator groups, as the code declares them

| Group | Operators | Declared today |
|---|---|---|
| Row-local (each output row comes from one input row, whatever the other rows are) | `SelectTagColumns`, `SelectDataColumns`, `DropTagColumns`, `DropDataColumns`, `SelectColumns`, `DropColumns`, `MapTags`, `MapData`, `MapColumns`, `AddTags`, `DropNulls`, `Index`, `Pick`, `Explode` | `ROW_BY_ROW = True` |
| Row-local by meaning, not declared | `Filter`, `TagBy` | `ROW_BY_ROW = False` (default) |
| Not row-local in general | `PolarsFilter` (a predicate may aggregate: `pl.col("x") > pl.col("x").mean()`), and every user operator (nothing proves its rows local, whatever it declares) | `ROW_BY_ROW = False` (a user operator may declare `True`) |
| Matched | `Join`, `SemiJoin`, `MergeJoin`, `Rejoin` | n-ary / binary |
| Whole-set | `Batch` (input order), `GroupBy` (order-free) | unary barrier |
| Planned (PRs 759, 760) | `RouteBranch` (row-local, `ROW_BY_ROW`), `Union` and `Reunion` (row-local per input) | specs only |

## 2. The interface that replaces `CacheMode`

### 2.1 Two settings on an operator job node

```python
job = op.PipelineJob(...)
with job:
    joined = frames.join(labels, label="joined")
    kept = joined.filter(op.col("score") > 0.5, label="kept")
    grouped = kept.group_by("subject", label="grouped")

# Saving: a record of each run's output. Any operator.
job.nodes["joined"].save_outputs = True

# Reuse: opt-in, and only where the key is certain.
job.nodes["kept"].save_outputs = True
job.nodes["kept"].reuse_saved_outputs = True      # row-local: keyed per input row

job.nodes["grouped"].save_outputs = True
job.nodes["grouped"].reuse_saved_outputs = True   # whole-set: only an identical input

job.nodes["joined"].reuse_saved_outputs = True
# ValueError: operator node 'joined' (Join) cannot reuse saved outputs: a matched
# operator has no certain key for a saved row (ITL-2236). Its outputs can be saved
# (save_outputs) and read with as_source().
```

- `save_outputs: bool`, default `False`. When `True`, every full run stores its output
  in the node's table, exactly as `LOG` does today: the run always computes (or reuses,
  below), and nothing stored is read during the run. Stored rows are read only by the stored
  view (`as_source()`, a loaded read-only node) and by publishing (ITL-2067).
- `reuse_saved_outputs: bool`, default `False`. When `True`, a run takes its output for the
  inputs it can match from the node's table, and computes the rest (section 4). It requires
  `save_outputs` (setting it while `save_outputs` is `False` raises `ValueError`; turning
  `save_outputs` off while reuse is on raises too). It is refused at the setter for an operator
  whose reuse kind (section 3) is `"none"`.
- Both are properties of `OperatorJobNode`, settable before or after databases are attached.
  `attach_databases(pipeline_database)` loses its `cache_mode` argument and only attaches.
  `OperatorJobNode.__init__` loses `cache_mode` and takes `save_outputs` and
  `reuse_saved_outputs` keyword-only (both `False`).
- Every check `attach_databases` makes today for a caching mode (`require_storable_tables`,
  the data-tag marker, the restriction refusal where it still applies) runs in the setter
  when a database is attached, and in `attach_databases` when the settings are already on.
  A refused setter changes nothing.
- A setter on a node of a job marked interrupted is refused by PR 756's guard (the setters
  are public members of a job node).

### 2.2 Saved with the job

Unlike `cache_mode`, the settings are written to the saved job: each operator node's
descriptor gets `"saved_outputs": {"save": true, "reuse": false}` (always written, both keys),
and `PipelineJob.load` restores them. A loaded read-only node is readable
(`LoadStatus.READ_ONLY`) exactly when `save` is `true` and a database is given, as today for
`LOG`/`REPLAY`. `_operator_node_from_recording` (`pipeline/job.py:672`) carries both settings
to a recompiled kept node in place of `_cache_mode`, so a loaded and extended job keeps them
(the ITL-2207 scenario, with PR 756 refusing the interrupted case).

**Open question Q1.** Should the settings also be declarable on the blueprint (an
`OperatorNode` in a `Pipeline`, e.g. `stream.join(other, label="joined", save_outputs=True)`),
so a template carries them? Recommendation: not in this issue. A job-level setting matches
where databases live today; a blueprint form can follow without a layout change.

**Open question Q2.** Names. Alternatives: `keep_output` / `store_output`, `reuse` /
`reuse_outputs`. Recommendation: `save_outputs` and `reuse_saved_outputs`; "save" matches
`stored_source()` / publishing vocabulary, and the reuse name says it reads what was saved.

### 2.3 What `CacheMode.OFF`, `LOG` and `REPLAY` become

| Old | New | Behaviour change |
|---|---|---|
| `OFF` | `save_outputs=False` | none |
| `LOG` | `save_outputs=True` | none in phase 1 (the table is whatever layout is current: `odb_v4` once ITL-2237 lands). In phase 2 the table is `odb_v5`: `odb_v4`'s columns plus the reuse columns |
| `REPLAY` | no equivalent | dropped. A user who wants to read what an earlier run stored uses the stored view: `job.nodes["x"].as_source()` or a loaded read-only job. Where reuse is certain, `reuse_saved_outputs=True` |

`CacheMode` is removed from `orcapod.types` and the docs (no alias: pre-0.4.0 rule).

## 3. Reuse kinds: one declaration per operator class

A class attribute on `StaticOutputOperatorPod`:

```python
REUSE_KIND: ClassVar[Literal["row", "whole_input", "none"]] = "none"
```

- `"row"`: each output row comes from one input row and depends on nothing else but the
  operator's configuration. Every builtin `ROW_BY_ROW` operator. Recommendation (Q3): derive it
  (`"row"` exactly when `ROW_BY_ROW` is true) rather than keep a second flag, since both state
  the same property; and declare `ROW_BY_ROW = True` on `Filter` and `TagBy`, which are
  row-local by meaning (each in its own small change, with the batch-region tests, because the
  flag also moves them into the record-batch region). `PolarsFilter` stays `"none"`: its
  predicate may aggregate over the whole input.
- `"whole_input"`: `Batch`, `GroupBy`.
- `"none"`: matched operators and every operator not listed; the default.
- Reuse is offered for builtin operators only (`BUILTIN_OPERATOR_TYPES`): a user operator that
  declares `ROW_BY_ROW` wrongly would get wrong rows back from storage, not only a different
  batching. Refused at the setter with a message saying so. (Q4: lift later with a documented
  contract.)
- Multi-input row-local operators (`Union`, `Reunion`, PR 760) declare `"row"` per input:
  each output row comes from one row of one input. The key is then the pair (input position in
  the operator's canonical order, input instance id); section 4.1 gives the recipe. `RouteBranch`
  (PR 759) is unary `"row"`.

## 4. The reuse keys

### 4.1 Row-local: the input row's instance id

Of the three row ids (`core/row_ids.py`):

| Id | Covers | As the key |
|---|---|---|
| entry id | user tags, system tags, labelled input data hash | **wrong**: a new instance of a known entry (same values, other source info tokens) would get back output rows carrying the earlier source info tokens. Every row-local operator passes source info tokens through, renames them with their column, or derives new ones from them (`Pick`, `Index`), so the output depends on the tokens |
| **instance id** | the entry id and the input's source info tokens in name order | **right**: it covers everything a row-local output depends on besides the operator's configuration, which the table path already covers (the pipeline hash holds the operator identity and the input schema). It is also the key a function node looks a row up by, so the two kinds of node agree |
| record id | node content hash, instance id, result id | not a key: it holds a random result id |

So the key of an input row is `row_ids.instance_id(arrow_hasher, entry_id, data)`, stored as
its labelled digest (`to_prefixed_digest()`). For a multi-input row-local operator the key is a
new labelled hash, `operator_input_row_v1`, over a one-row table (input position as `int64`,
the instance id's prefixed digest), built in `core/row_ids.py` beside the others. Unary
operators store the instance id itself: no new hash site.

The lookup selects a job's own rows first, exactly as ITL-2237's stored views do: by the
node hash (`__node_hash`, ITL-2237's column) and the node content hash
(`__node_content_hash`). With the default pipeline-hash scope one table holds the rows of
several nodes (other jobs, other bindings of the same pipeline); ITL-2237's node hash column
is what tells a job's own rows apart, so reuse never reads another node's rows, even though an
output row is a function of its input row alone. Within those rows the reuse key decides. The
instance id holds the source ids and record ids (system tags), so rows from different sources
never collide. A reused row is already stored under this node's hashes, so nothing is written
again for it.

### 4.2 Whole-set: a digest of the exact input

The key of a whole run is `operator_input_v1`: the SHA-256 (through the Arrow hasher) of a
one-row table holding one column, a `large_list<large_binary>` of the input rows' instance
ids (prefixed digests), defined once in `core/row_ids.py` beside the other preimages. The
operator decides the list's order:

- `Batch`: input row order (its groups are consecutive rows; the sync order is deterministic,
  per "Sync is deterministic").
- `GroupBy`: sorted by digest bytes, repeats kept (its output does not depend on input
  order: members are ordered by tags and record ids).

A run reuses only when the digest of its whole input equals a digest stored by an earlier
run, and that run's rows are complete (section 5). Anything else recomputes: a subset, a
superset, one changed source info token. The label names the algorithm (hash a list of
labelled instance ids); the ordering is the caller's input, fixed by the operator class,
which the table path already distinguishes.

New hash site (both phase 2): add `operator_input_v1` and `operator_input_row_v1` to the
"Hash site inventory" of `docs/reference/hashing.md` (class: stored value, labelled binary),
with their call sites, and to the label list in `CLAUDE.md` / `.zed/rules`.

### 4.3 Matched operators: none, for now

Finding which saved `A join B` rows apply to `Asub` and `Bsub` is a join over system tags,
about as costly as the join. Saving is supported; reuse is refused at the setter (section 2.1).

### 4.4 Cost, stated plainly

A row-local lookup computes each input row's instance id, which hashes the row's data, and
queries the table. That usually costs more than redoing a select or a filter. Reuse for
row-local operators is opt-in for that reason; it pays when the operator is costly
(`Explode` of long lists, a wide `MapColumns` over large binary columns) or when the rows must
be exactly those stored before. Two cheaper routes are allowed as optimizations without
changing the key: take an input row's instance id from an upstream function node that already
holds it (`FunctionJobNode.held_instance_ids`), and look up a batch of keys in one query.

## 5. Stored layout (phase 2): `odb_v5`

Phase 1 changes no column, so the current layout stays (`odb_v4` once ITL-2237 lands). Phase 2
starts from ITL-2237's `odb_v4` columns: the row key `_record_hash` (hash of the whole output
row with `__node_content_hash` and `__node_hash`), the output's user tags, data, system tags
and source info tokens, `__node_content_hash`, `__node_hash`, `__data_context`, and, outside
the key, `__pipeline_entry_id` and `__recorded_at`. Phase 2 adds columns, so the layout moves
to `odb_v5` (`OPERATOR_DB_SCHEMA_VERSION`, replacing `odb_v4` in `CURRENT_LAYOUTS`). Decision
D33 would let an unreleased layout keep its marker, but the coordinator's instruction (old
tables found by name and reported) needs the bump, and an `odb_v4` table read as current would
fail on its missing columns anyway (`require_stored_stream_column_names`).

New columns (every read into a stream drops them, like `_STORED_ONLY_COLUMNS`; which of them
enter the row key is stated after the table):

| Column | Type | Row-local | Whole-set | Matched |
|---|---|---|---|---|
| `__reuse_key` | `large_binary`, nullable | the input row's instance id (labelled), or `operator_input_row_v1` for a multi-input operator | the run's `operator_input_v1` digest | null |
| `__reuse_position` | `int64`, nullable | position of this output row among the rows of its input row (`Explode` gives several) | position in the run's output | null |
| `__reuse_count` | `int64`, nullable | how many output rows its input row gave | how many rows the run gave | null |

The reuse columns are written whenever `save_outputs` is on and the operator's reuse kind is
not `"none"`, also when reuse is off, so a node can turn reuse on later over rows it saved.

**The row key covers the reuse key.** One output row can be saved under several reuse keys:
`GroupBy`'s row for group A is the same row (same values, same folded system tags, same
`_record_hash` under ITL-2237's recipe) in a run over A and in a run over A plus B, whose
whole-input digests differ; a row-local `SelectDataColumns` gives the same output row for an
input row whose dropped data value changed between runs (same system tags, another instance
id). With ITL-2237's key alone, the second write would be skipped as a duplicate and the second
digest (or instance id) would never have a complete set of rows: a miss on every later run.
So when the reuse columns are written, `_record_hash` is the hash of the whole output row with
`__node_content_hash`, `__node_hash`, `__reuse_key`, `__reuse_position` and `__reuse_count`
(one recipe, in the operator node beside today's). Each row carries the count of the full
output set it came from, including when the writer stores that set in batches.
For saved rows from a `"none"` operator, the reuse columns are null and the recipe is
ITL-2237's unchanged.

- Each reuse key keeps its complete row association: a row shared by two whole-input digests
  is stored twice, once per digest, with identical user columns. Runs over disjoint row sets
  share no output row and are unaffected.
- **A colliding write** (a row whose `_record_hash` the table already holds) is skipped, as
  today. A collision is the same output row saved for the same reuse key, position and count.
  If concurrent writers save `[A, B]` and `[A]` for the same key, both copies of `A` are kept
  because they carry different counts. The same holds for sequential writes in either order.
- **The stored view** (`as_source()`, publishing) may therefore hold one output row several
  times with different reuse bookkeeping. It serves the most recent readable row per lineage
  (`DerivedSource`'s rule). The copies are identical in every column it serves. The existing
  tie rule still applies if copies share a recording time.

- **A reuse read** checks all rows for the key within the current data context, node hash and
  node content hash, as ITL-2237's stored views select. It refuses the key, naming it in an
  error like `CachedSourceChangedRowError`, if the rows lack a shared positive count or any
  row has a duplicate, null or out-of-range position (`0 .. count-1` is valid). This check
  happens before looking for a complete set, so conflicting writers' rows are never served
  by picking one set.
  A hit requires one agreed count and exactly one row at each position. If rows are missing
  without a conflict (a failure between batches, for example), the read misses and recomputes.
- **An input row with no output** (filtered out, `Explode` of an empty list) stores no row,
  so it is a miss and recomputes every run. Conflict detection covers nonempty saved sets.
  (Q5: a separate input ledger table, `oin_v1`, would record zero-output inputs;
  recommendation: not now.)
- **Order**: a run that mixes hits and misses emits rows in input order, each input row's
  rows by `__reuse_position`, exactly the order a full computation gives.

## 6. Restrictions (ITL-1219)

The refusal exists because a cache is kept under the node's identity, which a restriction is
not part of. Under this spec:

| Operator kind | Save over a restricted read | Reuse over a restricted read |
|---|---|---|
| Row-local, proven: a builtin operator declaring `ROW_BY_ROW` (in phase 2, `REUSE_KIND = "row"`) | **allowed**: every saved row is a function of its own input row, so rows saved under any restriction are correct rows of the unrestricted output | **allowed**: each input row is looked up on its own; `Asub` gets exactly its rows |
| Matched, builtin (`Join`, `SemiJoin`, `MergeJoin`, `Rejoin`) | **allowed**: an inner-join row of `Asub ⋈ Bsub` is a row of `A ⋈ B` (same matched input rows, same values and system tags); likewise for `SemiJoin`, `MergeJoin`, `Rejoin` | no reuse |
| Whole-set (`Batch`, `GroupBy`) | **refused** (as today): a group computed over a subset is not a row of the unrestricted output, and the stored view would list two rows for one group key, one per restriction | the digest is exact, so reuse itself would be correct; but reuse requires saving, which is refused here |
| Not proven row-local: `PolarsFilter`, `Filter` and `TagBy` until they declare `ROW_BY_ROW` (Q3), and every user operator | **refused**, treated as whole-set: a `PolarsFilter` predicate may aggregate over its whole input. With `pl.col("x") > pl.col("x").mean()`, a restricted input `x = [1, 2]` saves the row `2`, which the unrestricted input `[1, 2, 3]` does not produce (it keeps only `3`), so the stored view would hold a row that is not a row of the unrestricted output. A user operator may declare `ROW_BY_ROW` wrongly, so its declaration proves nothing | no reuse (section 3) |

So `refuse_restricted_operator_cache` becomes `refuse_restricted_saved_outputs(node,
save_outputs)`, which allows exactly the first two rows of the table (an allow list: a builtin
operator class declaring `ROW_BY_ROW`, or one of the four builtin matched operators) and
refuses every other operator, at the same points (setter, `attach_databases`, `bind`, the
`upstreams` setter, `execute`, `async_execute`, `async_execute_batches`, the start of
`job.run()`, `run_async()` and a node's `run()`). An operator added later is refused until it
is added to the allow list with its reason. The `TODO(ITL-1219)` comment moves with it,
reworded to the remaining cases. Lifting the whole-set case needs a stored view that selects
rows by run (Q6; recommendation: a later issue, since it touches `DerivedSource`'s selection
rule); the same would lift it for `PolarsFilter` and user operators.

## 7. Stale tables and old formats

### 7.1 Stale-table accounting

Unchanged mechanism. In phase 2, `odb_v4` leaves `CURRENT_LAYOUTS` (`odb_v3` already left it
with ITL-2237), so an `odb_v3` or `odb_v4` table under the node's hash-free name prefix is
found by name (`find_stale_tables(...,
name_path=node_uri[:1])`) and reported once per attached database through
`account_for_stale_tables(..., delivers_side_effects=False)`
(`OperatorJobNode._account_for_stale_tables`, `operator_node.py:1737`). It is never read as
current and never modified.

### 7.2 Reading old `odb_v3` and `odb_v4` tables: cost, and recommendation

The developer accepts dropping support (operator caching is rarely used). Reading them would
cost:

- Code: further accepted layouts for the stored view only (an `odb_v3` or `odb_v4` row has no
  reuse key, so it can never serve reuse; an `odb_v3` row has no node hash either, so it cannot
  be selected as a job's own row); a read path that tries `odb_v5` then the older layouts and
  merges rows of several layouts, with their differing bookkeeping columns, in `_read_current_context_records`
  and `DerivedSource`'s selection; and an exception to the rule "a table at an older layout is
  never read as current" in `contexts/stored.py`.
- Layout rules: a new notion of "readable older layout" beside `CURRENT_LAYOUTS`, which no
  other table kind has.
- Tests: every stored-view test once per layout and over mixed tables, plus stale-accounting
  tests proving `odb_v3` and `odb_v4` are not reported when readable.

**Recommendation: drop.** It is not difficult in isolation, but it adds a layout rule no other
table has, for a feature with no users before 0.4.0 (the table has not shipped in a release).

### 7.3 Saved jobs and descriptors naming `cache_mode`

Job files do not record `cache_mode` (section 1.2), so an ordinary saved job loads unchanged:
its operator nodes get `save_outputs=False`, as they get `OFF` today. A descriptor that does
hold a `cache_mode` key (a stored-source descriptor written by `stored_source.py:457`, or a
hand-written file) **fails on load**, never silently changes meaning:

```
ValueError: operator node 'joined' was saved with cache_mode='log', which this version
of Orcapod no longer has (ITL-2236). Use save_outputs=True to store its output, and read
what an earlier run stored with as_source(). Save the job again with this version.
```

For `replay` the message says that replay is gone, and points to `as_source()` and, for
row-local and whole-set operators, `reuse_saved_outputs=True`. Recommendation (Q7): refuse
every `cache_mode` value, `off` included: one rule, and such a file was written by an earlier
build. The silent fallback at `operator_node.py:1284` (unknown value becomes `OFF`) goes away
in either case. No compatibility shim (pre-0.4.0 rule).

## 8. Sync and async paths

All three execution paths make the same decision with one helper, so they give the same rows
in the same order with the same types:

- **Sync** (`execute`, `run`): before computing, compute the keys (row-local: per input row;
  whole-set: one digest), look them up, compute the operator over the misses only (row-local)
  or not at all (whole-set hit), merge in input order, store new rows when saving.
  `_load_cached_stream_from_db` and `_replay_from_cache` are removed with `REPLAY`.
- **Async, row channels** (`async_execute`): row-local reuse looks up each arriving row (in
  batches of arrivals) and forwards hits and computed rows in arrival order; whole-set needs
  every input row before the digest, as the operator already does (barrier).
- **Async, record batches** (`async_execute_batches`, the stage 5a region): a row-local
  operator handles each batch: keys of the batch, one lookup, the operator over the batch's
  misses (`static_process` on the filtered batch), the batch's output assembled in row order
  and sent. A whole-set operator is a barrier (`to_stream()`): digest, then hit or compute.
  `_replay_batches` is removed. The region's rules stay: the output holds its end
  (`hold_end=True`) until the store completes; a failed store reaches readers as
  `UpstreamFailedError`.
- **Load-only runs**: nothing is stored, as today. Reuse still reads (a load-only run reads
  stored results), and misses are computed (an operator is not a stored computation).
- The equivalence test (`tests/test_core/operators/test_async_sync_equivalence.py`) covers each
  reuse kind on all three paths.

## 9. Effect on related work

- **ITL-2067 (publishing operator outputs).** "Cache mode stores its output (`LOG` or
  `REPLAY`)" becomes "`save_outputs` is on". An operator node with `save_outputs=False` is not
  published. Publishing reads the stored view, which is unchanged in phase 1 (ITL-2237's
  `odb_v4`) and reads `odb_v5` in phase 2. ITL-2067's "no change to the operator-output
  layout" holds for phase 1. Recommendation:
  land phase 1 before ITL-2067, so publishing is written against the new setting.
- **ITL-509 (ephemeral operator results).** Its "three-tier model (off / log / replay)" is
  gone; an ephemeral operator result becomes "save into the ephemeral database". Reuse from an
  ephemeral store is within one session only. The design stays with ITL-509; this spec only
  removes the vocabulary it was written against. `set_ephemeral_database` stays a no-op.
- **ITL-2207 and the ITL-2210 mark (PR 756).** PR 756 resolves ITL-2207 by refusing an
  interrupted job. This spec replaces the carried `_cache_mode` (`job.py:672`) with the two
  settings, and additionally saves them in the job file, so a loaded and extended job keeps
  them (today it starts at `OFF`). The setters are public node members, so PR 756's guard
  refuses them on a marked job.
- **Routing and union (PRs 759, 760).** Both specs say a branch or union "with `LOG` or
  `REPLAY` keeps its own operator cache (`odb_v3`)". With this spec: each `RouteBranch` is a
  unary row-local operator (`REUSE_KIND = "row"`, saving and reuse as any row-local operator,
  its own table under its own pipeline hash). `Union` and `Reunion` are row-local per input
  (section 3); their reuse key is `operator_input_row_v1`. A routing branch over a restricted
  source can save (row-local), lifting PR 759's section 7 refusal. Whichever lands second
  updates the other's wording.
- **`Filter` and `TagBy`.** Declaring them `ROW_BY_ROW` (Q3) moves them into the record-batch
  region as well; that is its own change with its own tests.

## 10. Provisional status

| Part | Status | Why |
|---|---|---|
| `save_outputs` (phase 1) | frozen at 0.4.0 if it lands before | a plain rename of `LOG`; no hash, no layout |
| `reuse_saved_outputs` and `REUSE_KIND` (phase 2) | provisional (`warn_provisional_use(..., record_identity=False)`, as for `PipelineJob.load(read_only=True)`) | which operators qualify, and the hit rule, may change |
| `odb_v5` columns and the labels `operator_input_v1`, `operator_input_row_v1` (phase 2) | frozen with the release that ships them | stored values carry them; changing them needs a new layout and label |
| Restriction rules (section 6) | as decided; the refusal for whole-set and not-proven-row-local operators is for now (Q6) | |

No golden hash moves in either phase: no pipeline, content or node hash, source id, record id
or table path changes; only the layout component of the path (`odb_v4` to `odb_v5`) in phase
2, which no golden pins. The golden cases that build operator nodes with `LOG`
(`tests/test_hashing/test_hash_label_rule.py`, `test_wrong_hash_findings.py`,
`test_arrow_schema_identity.py`, `test_type_hash_registration.py`) switch to `save_outputs` and
must give identical values.

## 11. Phasing (recommendation)

1. **Phase 1, interface only (small; could land before 0.4.0).** Remove `CacheMode`; add
   `save_outputs` (= `LOG`), `reuse_saved_outputs` defined but refused for every operator
   ("not yet available, ITL-2236") or not added yet (Q8; recommendation: not added yet);
   remove `REPLAY` and its three replay paths; save the setting in the job file; the
   `cache_mode` refusal on load; restriction refusal narrowed to operators not proven
   row-local or matched (section 6). No layout
   change (the current layout stays: `odb_v4` once ITL-2237 lands), no new hash.
2. **Phase 2, reuse (after 0.4.0).** `REUSE_KIND`, the keys, `odb_v5`, the stale accounting
   of `odb_v3` and `odb_v4`, the three execution paths, the hash-site entries.

## 12. Open questions, with recommendations

| # | Question | Recommendation |
|---|---|---|
| Q1 | Settings on the blueprint too? | Not now; job nodes only |
| Q2 | Names | `save_outputs`, `reuse_saved_outputs` |
| Q3 | `REUSE_KIND` as its own flag, or derived from `ROW_BY_ROW`? `Filter`, `TagBy`? | Derive from `ROW_BY_ROW`; declare it on `Filter` and `TagBy` in their own change; `PolarsFilter` never |
| Q4 | Reuse for user operators? | Builtin only for now |
| Q5 | Record zero-output input rows (input ledger table)? | No; a miss recomputes, cheap and correct |
| Q6 | Save a whole-set or not-proven-row-local operator (`PolarsFilter`, user operators) over a restricted read? | Refuse for now; needs a stored view selecting by run |
| Q7 | Refuse `cache_mode: "off"` on load too? | Yes: refuse every `cache_mode` value |
| Q8 | In phase 1, add `reuse_saved_outputs` refusing, or not at all? | Not at all until phase 2 |
| Q9 | Read old `odb_v3` and `odb_v4` tables? | No (section 7.2) |

## 13. Migration of every `CacheMode` use

- **Source** (section 1.1, every line): `types/__init__.py` (remove the enum and export);
  `core/nodes/operator_node.py` (properties, `__init__`, `attach_databases`,
  `require_storable_tables`, `from_descriptor` with the new refusal, `execute`, `run`,
  `_compute_and_store`, `async_execute`, `async_execute_batches`; remove
  `_load_cached_stream_from_db`, `get_cached_output`, `_replay_from_cache`, `_replay_batches`);
  `pipeline/restrictions.py` (narrowed refusal); `pipeline/job.py` (`:672` carry, `:1437` and
  `:1534` checks and installation, `:1946` docstring, `:2690` flush note);
  `pipeline/graph.py` (write `saved_outputs`); `pipeline/stored_source.py` (`:457`, `:555`: write
  and carry `saved_outputs`).
- **Docs**: `docs/api/types.md:83` (remove `CacheMode`); `docs/concepts/function-pods.md`
  (`:985`-`:997`, `:1038`, `:1224`-`:1230`: rewrite the operator-cache paragraphs around saving,
  the stored view and, in phase 2, reuse); `docs/concepts/data-tags.md` (`:383`-`:407`: `LOG`
  and `REPLAY` wording); `docs/concepts/pipeline-job.md` (`:300`, `:396`); `docs/concepts/sources.md` (`:1089`-`:1095`,
  the restriction refusal); the `odb` row of the layout table in `docs/reference/hashing.md`
  (phase 2). `docs/dev/` plans, specs and scripts are historical and are not edited.
- **Tests**: 89 files under `tests/` mention `CacheMode` or `cache_mode`; 85 use `LOG`, 35 use
  `REPLAY` (lists: `grep -rlE "CacheMode\.(LOG|REPLAY)|cache_mode" tests`). Mechanical:
  `cache_mode=CacheMode.LOG` becomes `save_outputs=True` (or the property). Every `REPLAY` test
  is decided one by one: a test of reading stored rows moves to the stored view
  (`as_source()`, a loaded read-only node); a test of replay semantics is deleted or, for a
  row-local or whole-set operator in phase 2, rewritten as a reuse test;
  `tests/test_core/operators/test_operator_node_cache_mode.py` is replaced by the tests of
  section 14. `CLAUDE.md` and `.zed/rules` (operator cache, restrictions, the "REPLAY replays
  every logged run" line, the layout list in phase 2) change in the same PR.

## 14. Test plan

Every test uses two or more tag columns and two or more data columns, in more than one
arrangement, inputs in more than one order, sync and both async paths (row channels, record
batches), several operator kinds.

**Phase 1**

- `save_outputs=True` stores exactly the rows `LOG` stored (same columns, `_record_hash`,
  entry ids) for a row-local, a matched and a whole-set operator; `False` stores nothing.
- The setting survives save and load, a normal recompile, and a loaded and extended job (the
  ITL-2207 scenario, sync and async); a marked job refuses the setter (with PR 756).
- A descriptor with `cache_mode` `log`, `replay` or `off` fails to load with the message naming
  the mode and the replacement; an unknown value fails too (no silent `OFF`).
- Save over a restricted read: accepted for a row-local operator and for `Join`; refused for
  `GroupBy`, `Batch`, `PolarsFilter` and a user operator (one declaring `ROW_BY_ROW` too) at
  every refusal point, before anything is read or written. In particular a `PolarsFilter`
  with an aggregate predicate (`pl.col("x") > pl.col("x").mean()`) over a restricted source
  is refused, and nothing is stored.
- A published operator output (with ITL-2067) is readable when `save_outputs` is on, absent
  when off.

**Phase 2**

- Row-local reuse: a run over `A`, then a run over `Asub` (a restriction, and a narrower
  source) reuses exactly `Asub`'s rows and computes nothing for them (an operator spy counts
  calls); the rows, order, types, system tags and source info tokens equal a fresh
  computation. Same with input rows in another order, and with tag and data columns arranged
  differently.
- Reuse key certainty: same values with different source info tokens is a miss; a changed
  data value is a miss; a row saved by another node in the same table (another job, or another
  binding of the same pipeline hash: another node hash or node content hash) is never read,
  as in ITL-2237's stored views.
- `Explode`: an input row giving several output rows is reused whole, in position order; a
  table with one of its rows removed by hand is a miss for that input row (partial write).
- Mixed hits and misses keep input order on all three paths.
- Whole-set: an identical input reuses; a subset (`Asub`), a superset and a single changed
  source info token recompute; `Batch` with the same rows in another order recomputes,
  `GroupBy` reuses.
- Matched: `reuse_saved_outputs=True` on `Join`, `SemiJoin`, `MergeJoin`, `Rejoin`,
  `PolarsFilter` and a user operator is refused at the setter; `A join B` saved, then
  `Asub join Bsub` computes and gives correct rows.
- Two stored row sets for one key with different content and the same count are refused on
  read. With `[A, B]` and `[A]` under one reuse key, both copies of `A` survive and reuse
  refuses the key. Check both sequential write orders and concurrent writers.
- One output row under two keys: `GroupBy` saved over A, then over A plus B (group A's row is
  identical in both), then each input again: both reruns reuse, and the table holds group A's
  row once per digest; likewise a `SelectDataColumns` input row whose dropped value changed
  between runs. A repeated write of the same row, key, position and count is skipped. The
  stored view gives group A's row once.
- `odb_v3` and `odb_v4` tables under the node's name are reported by stale accounting, never
  read; rows of
  another data context are never reused.
- Load-only runs reuse but never write.
- Hash-site inventory and label-rule tests cover `operator_input_v1` and
  `operator_input_row_v1`; no golden value moves.
