# ITL-1553: source equivalence replaces one source object per content hash

Status: spec for developer review. No implementation yet. No hash, stored path, saved
format or golden value moves.

## Summary

Today a pipeline or job refuses two distinct source objects with one content hash
(ITL-1469 stopgap, `require_consistent_sources` in `pipeline/source_consistency.py`).
The developer's decision SOURCE-EQUIVALENCE (2026-12-10) replaces that rule: two such
objects are accepted when they are **equivalent**, as their source kind defines it, and
refused with `InconsistentSourceError` otherwise.

Recommendations in one place:

- Add a named comparison, not a new `__eq__` (option B below). A required member of
  `SourceProtocol`, `equivalence_difference(other) -> str | None`: `None` means
  equivalent; otherwise a short text saying what differs, used in the error.
- In-memory sources compare their rows, strictly (every bit counts), at most once per
  object and only when two objects collide.
- Readers compare where they read and how (location, read settings, snapshot marker),
  and read no row.
- Wrappers unwrap or compare what they wrap, plus their own settings. A cache is never
  equivalent to the source it caches.
- The check stays where it is today (one function, every existing call site). Only the
  line `if first is not source` changes.

## 1. Survey: where sources, streams and identity objects are compared

How Python equality is defined today:

| Place | Definition |
|---|---|
| `core/base.py:255` `ContentIdentifiableBase.__hash__` | `self._object_hash().to_int()`; default `_object_hash` is `content_hash()` |
| `core/base.py:269` `ContentIdentifiableBase.__eq__` | `identity_structure()` equality |
| `core/streams/base.py:761` `StreamBase._object_hash` | `graph_hash(self)`: content hash, or the name-based hash when unbound |
| `core/nodes/source_node.py:845` slot `_object_hash` | the bound source's `_object_hash` |
| `core/nodes/source_node.py:2530` `SourceJobNode.identity_structure` | the bound source's `identity_structure()`, so a bound slot `==` its source |
| `core/nodes/function_node.py:1399`, `core/nodes/operator_node.py:742`, `:1001` | a read-only or loaded node keys by its saved or current content hash |
| `pipeline/loaded_side_effects.py:143`, `:242` | loaded side-effect nodes, same pattern |
| `core/sources/cached_source.py:437` `CachedSource.identity_structure` | the wrapped source's, so a cache `==` its source today |
| `core/sources/source_proxy.py:287` `SourceProxy.identity_structure` | the saved content hash |
| `hashing/semantic_hashing/content_identifiable_mixin.py:171`, `:184` | the mixin (content hash); not used by sources or streams |

Every use, with what it needs:

| Use | file:line | Compares by | Needs |
|---|---|---|---|
| One object per content hash (the rule this spec replaces) | `pipeline/source_consistency.py:404-419` | `first is not source`, keyed by content hash text | **changes to equivalence** |
| Same source id: schema and key columns agree | `pipeline/source_consistency.py:421-436`, `:439-454` | schema hashes, key tuples | unchanged |
| Walk to registered sources | `pipeline/source_consistency.py:327-366` (`root_source_uses`) | `id()` | identity, unchanged |
| Binding independence and cycles (ITL-1559) | `pipeline/source_consistency.py:187-290` | `id()` | identity, unchanged |
| One restriction per source identity | `pipeline/restrictions.py:235` | content hash text | content-hash equality, unchanged |
| Capture: one object through a slot and directly | `pipeline/base.py:132` (`CaptureLeaf.is_object`), `:683` | `is` | identity, unchanged |
| Capture: two leaves with one node hash | `pipeline/base.py:705` | node hash text, capture key | unchanged (see 5.7) |
| Capture keys and `_source_streams` | `pipeline/base.py:462-479`, `:822` | content hash text | content-hash equality; the first object stays the held one (5.6) |
| Slot name collisions | `pipeline/base.py:68`, `:1083-1131` | source name, schemas | unchanged (equivalent sources share one content hash, so never reach it) |
| Slots still as captured (ITL-1559 stopgap) | `pipeline/job.py:451-471` (`_require_original_bindings`) | `is not` | identity; open question Q5 |
| Prebuilt streams, another job's slots (ITL-1559 stopgaps) | `pipeline/job.py:473-524` | `id()` | identity, unchanged |
| Template import: same content hash needs same saved config | `pipeline/job.py:3226-3292` | `to_config()` equality | config equality; a precedent for readers (3.2) |
| Load: sources opened from a saved job | `pipeline/job.py:3846-3852`, `:3974` | `require_consistent_sources` | **changes with the rule** |
| Bind, slot setter, run start, node runs | `pipeline/job.py:1319`, `:2286`; `core/nodes/source_node.py:2347`, `:2255`; `core/nodes/function_node.py:677`; `core/nodes/operator_node.py:2161` | `require_consistent_sources` | **change with the rule** |
| Compile, capture, `from_invocations` | `pipeline/base.py:478`, `:986`, `:1572` | `require_consistent_sources` | **change with the rule** |
| DAG vertices (job nodes) | `pipeline/dag.py:121-170` (`OrcaDAG._attrs` dict) | `__hash__` + `__eq__` | content-hash equality: equal nodes merge |
| Compiled DAG membership | `pipeline/dag.py:390-400` | `is` (other graph objects raise `UndefinedGraphMembershipError`) | identity, unchanged |
| Unique node hashes in a DAG | `pipeline/dag.py:581-607` | `is`, then node hash text | unchanged |
| Operand positions of an operator | `core/nodes/operator_node.py:231` (`ordered_operator_inputs`) | dict keyed by stream | content-hash equality (equal slots share a predecessor) |
| Run graphs and results | `pipeline/node_run.py:676`, `:747-750`, `:1004-1013`; `pipeline/sync_orchestrator.py:109`; `pipeline/async_orchestrator.py:254-357`; `pipeline/result.py:83`; `pipeline/run_summary.py:663` | dicts keyed by job nodes | the DAG's equality; job nodes only, never root sources |
| Identity-chain edges, reported diagnostics | `core/identity_chains.py:418-425`; `core/data_tags.py:65` | `WeakValueDictionary` keyed by `id()` | identity |
| Global source registry | `core/sources/source_registry.py:55` | `is` under a source id | identity; only warns (5.8) |
| Constant interning (PR 753) | `WeakValueDictionary` keyed by (context key, name, values) | value tuple | not source `__eq__` |
| Tests that rely on equality | `tests/test_hashing/test_identity_chains.py:1593-1595` (`source == slot`, `hash(source) == hash(slot)`, `{source: 1}[slot]`) | `__eq__`, `__hash__` | content-hash equality |

What the survey shows:

- No code path relies on `==` between two **root sources** to decide anything. The rule
  that matters is one `is` test in `require_consistent_sources`.
- Where equality is used implicitly (DAG vertices, run dicts, operand positions), the keys
  are job nodes and slots, and they need **content-hash** equality: a bound slot equals
  its source, and equal nodes merge. That must not change.
- Graph membership was moved off `==` on purpose (`CompiledDAG`, ITL-1559).

## 2. Choice: `__eq__` (A) or a named comparison (B)

**Recommendation: (B)**, a required member of `SourceProtocol`:

```python
def equivalence_difference(self, other: SourceProtocol) -> str | None:
    """None when the two sources are equivalent; otherwise what differs."""
```

with one module helper, `source_consistency.source_difference(a, b)`, that every caller
uses. It short-circuits `a is b`, and gives the same answer in both orders.

Why not (A), redefining `__eq__` on sources:

| Consequence of (A) | Why it is a problem |
|---|---|
| `__eq__` would read rows (in-memory kinds) | It runs inside every dict, set and DAG lookup whose hashes collide. Its cost would be hidden and unbounded. |
| `__eq__` could raise (an unbound proxy, a table that cannot be compared) | An exception from a dict lookup is hard to read and hard to place. |
| `source == slot` breaks symmetry | `slot.__eq__(source)` stays identity-structure equality. `source.__eq__(slot)` would be equivalence. Python requires both answers to match. `test_identity_chains.py:1593` pins today's answer. |
| A cache stops being `==` its source | Today they share an identity structure. (A) would split them in every dict, with no caller asking for it. |
| A bool says nothing | The refusal must say what differs (section 6). (A) needs a second method for that anyway. |

With (B), `__eq__` and `__hash__` stay exactly as they are. Every use in the survey is
unaffected. The only behaviour change is the one rule, in one function.

## 3. Per-kind rules

### 3.1 What every kind compares first

`RootSource` implements the shared part. A kind adds its own record, and wrappers
override the method (3.4).

1. `a is b`: equivalent, nothing else is read.
2. Same class and same `SOURCE_VERSION`. A cross-class pair is decided only by the
   wrapper rules (3.4). Two unrelated kinds cannot collide: the kind part of the source
   id is in the content hash.
3. Same data context key.
4. Same restriction: `condition` (the `Condition` value equality, already defined) and
   `row_limit`.
5. The kind's own record (3.2, 3.3), compared field by field in a fixed order. The first
   differing field is the difference.

Source id, Arrow schema and key columns are not compared again. The check runs only when
the content hashes are equal, and the content hash covers them.

A test guards the records against drift: every key a kind's `to_config()` writes must be
either in its equivalence record or on that kind's short exclusion list (for example
`batch_rows`, which changes how rows travel, not which rows).

### 3.2 Readers: location and read settings, no row read

| Kind | Compared | Never read | Cost |
|---|---|---|---|
| `CSVSource` | resolved file path (`_access_path`, the path pinned at build, never the text as given); declared `schema` (exact Arrow schema, metadata included) or none; `tag_columns`; `tag_only_columns`; `record_id_columns`; snapshot marker `_file_state` | file contents | O(1) |
| `DeltaTableSource` | resolved path or URI; `tag_columns`; `tag_only_columns`; `record_id_columns`; loaded table version | table files | O(1) |
| `SQLiteTableSource` | resolved database path; table name; `tag_columns`; `tag_only_columns`; `record_id_columns` | rows | O(1) |
| `PostgreSQLTableSource` | the server the connection reached (host, port, database; the same normalisation as its default name); schema and table; tag, tag-only and key columns | rows, credentials | O(1) |
| `DBTableSource` (generic connector) | connector configuration; table name; tag, tag-only and key columns | rows | O(1) |
| `SpiralDBTableSource` | project, dataset, table name, table id, overrides; `tags_as_data`; tag, tag-only and key columns; given `asof` and the pinned version (`_asof`); `max_rows`; condition and limit (3.1) | rows | O(1) |
| `PollingSource` | impl class; `impl.identity()`; `impl.to_config()`; `polling_config`; tag and key columns | nothing is polled | O(1); see Q3 |

A snapshot marker (CSV file state, Delta version, SpiralDB pinned version) is part of the
read: two readers of one file built before and after it changed hold different rows.
They are not equivalent. The remedy in the error is to build the source once.

No connection string, password or credential ever appears in an error text. A difference
in connection settings is reported as "the connection differs".

### 3.3 In-memory sources: rows

Kinds: `ArrowTableSource`, `DictSource`, `ListSource`, `DataFrameSource`, `Constant`
(PR 753). Each holds an Arrow table (directly or through its internal
`ArrowTableSource`). Compared:

- `tag_columns`, `tag_only_columns`, `record_id_columns`, `hash_in_key_order`;
  `ListSource`'s name; then
- the held rows, strictly.

**Strict rows.** Two tables are equal when they have the same Arrow schema (names, types,
nullability at every depth, field metadata), the same number of rows, and every value
equal bit for bit:

- `-0.0` differs from `0.0`. Two NaNs are equal only with the same bits.
- A null equals a null. The bytes under a null slot are not compared.
- A library value (an array, a data frame in a cell) is compared by its stored bytes.
- A SpiralDB entry reference is compared as the stored reference. Nothing is fetched.

This is stricter than the float rule in hashing, on purpose. The float rule decides
which hashes match. Equivalence decides whether one object may stand in for another.
Two tables whose hashes match but whose stored bits differ would give a job different
stored values depending on which object it read. PR 753 refuses `-0.0` in a `Constant`
for the same reason.

**Row order.** A source without key columns names rows by position, so the order
counts. A source with key columns compares rows in key order
(`arrow_utils.key_row_order`), because no result may depend on the order of its rows
(ITL-1271). See Q2.

**How, without hashing twice.** The default source id hashes the table under `arrow_v1`,
which normalizes floats, so it cannot prove strict equality. A given source id hashes
nothing (PR 747 defers it). So:

1. Cheap checks first: schema, row count, settings.
2. Then one strict digest per object, `hash_table_strict` (`arrow_strict_v1`, every bit
   counts, null slots handled), computed lazily and memoized on the source object.
   It runs only when two objects collide, at most once per object. A third colliding
   object reuses the first two digests.
3. Shortcut: when both have default ids and no column holds a float at any depth
   (logical storage included), equal ids already prove equal rows, if the implementation
   confirms that `arrow_v1` and `arrow_strict_v1` differ only in the two float options.

Cost: one pass over each colliding object's rows, once. The digest is used only for this
comparison: it is never stored, shown or put into a name. The hash-site inventory needs
a row for it (Q6).

### 3.4 Wrappers

| Wrapper | Rule |
|---|---|
| `CachedSource` vs `CachedSource` | Equivalent when the wrapped sources are equivalent (recursively) **and** the cache database is the same (same object, or equal database configuration) **and** the resolved cache table path is the same (`cache_path`, `cache_path_prefix`, `cache_path_given`). |
| `CachedSource` vs a plain source (its own or any other) | Never equivalent. A cache can present rows its source no longer has, and lack rows the source has gained. |
| `SourceProxy`, bound | Compare its delegate in its place (both sides are unwrapped, so the order of the pair does not matter). |
| `SourceProxy`, unbound | Equivalent to nothing but itself. It has no rows; the error says to bind it. |
| `DerivedSource` over a job node (`node.as_source()`, `stored_source()`) | Same origin (the same node object, or the same stored scope: job path, node content hash, database location), same `record_id_columns`, same given source name. |
| `DerivedSource(tags_as_data=...)` over a source | Origins equivalent (recursively), same sorted mapping, same `record_id_columns`, same given source name. |
| A restricted source (`where()`, `limit`) | The unrestricted rules, plus condition and limit (3.1). Two `where()` calls with equal conditions give equivalent objects. |
| `Constant` | The in-memory rule. Interning makes equal values one object, so the check usually stops at `a is b`. |

## 4. The ITL-1553 wrapper cases

| Case | Decision | Can the two hold different rows? | Consequence |
|---|---|---|---|
| A source and a `CachedSource` over it | Refused | Yes: the cache keeps rows the source dropped, and misses new ones until it is read | A job must read one of them. The error names both kinds and says "a cache is not equivalent to the source it caches". |
| Two `CachedSource` over one source, same database and path | Accepted | Briefly: each object holds the rows it last read. Both read one cache table, and each re-reads when the wrapped source's modified time moves. | The job reads through the first object. |
| Two `CachedSource` over one source, different databases or paths | Refused | Yes: two tables | Error names "cache database" or "cache path". |
| Cache over cache, vs the inner cache | Refused | Yes, as for a cache and its source | |
| Two identical cache-over-cache stacks | Accepted | As for two caches | Recursive rule. |
| Two `node.as_source()` on one node | Accepted | Briefly: two snapshots. Each re-reads when the node's modified time moves (the wrapper rule in CLAUDE.md). | The job reads through the first object. |
| Two `DerivedSource` with equal arguments | Accepted (job node: as above; `tags_as_data`: origins equivalent) | As above | |
| A source and a `SourceProxy` restored for it, proxy bound to it or to an equivalent source | Accepted | No: the proxy reads through its delegate | |
| A source and an unbound `SourceProxy` | Refused | The proxy has no rows | Error: bind the proxy. |
| A cache and a proxy restored for the cache | As for two caches, through the delegate | | |

The "briefly" cases are accepted because both objects read the same place and catch up
at the same signal. A run checks its sources first (ITL-1102), so within a run they
agree. A `head()` between runs may show the older snapshot of one of them. Q4 asks
whether that is acceptable.

## 5. Interactions

### 5.1 ITL-1559 stopgaps

Unchanged. Another job's slots and nodes are refused, prebuilt streams over slots are
refused, and binding independence and cycle checks run as before. They compare by
identity and ask about graph structure, not about rows. Equivalence only answers "may
these two objects share one content hash".

### 5.2 Restrictions

Equivalence includes the condition and the limit, so two equivalent sources never break
"one restriction per source identity". `require_one_restriction` stays as the net for
paths the pairwise check does not compare: it walks every stream to the sources it reads
(`sources_read`), through wrappers and operator chains. The remedy
text "Call where() once and reuse the resulting source object" goes away: two `where()`
calls with equal conditions are now accepted.

### 5.3 The interruption mark (ITL-2210, PR 756)

The check reads and changes nothing in the job. It runs in the check phase of each
operation (`_prepare_compile`, bind before it binds, the start of a run), before
`_mark_interrupted`. A refusal leaves no mark. The strict digest memo lives on the
source object, not on the job, so an interruption cannot leave it half written.

### 5.4 Binding and rebinding

`bind` to an object equivalent to one another slot already reads is accepted, as one
shared object is today. A bind to a non-equivalent object with the same content hash is
refused before any binding changes, as today.

### 5.5 Saved jobs and `SourceProxy`

No saved format changes. A save writes the held object's configuration. On load, the
check among opened sources (`pipeline/job.py:3847`) uses equivalence: two saved
configurations that rebuild to equivalent sources both open. Today the second becomes a
proxy ("conflicts with an already opened source").

### 5.6 Which object the graph holds

Capture keys are content hashes. The first object captured under a key is the one the
graph holds (`_source_streams`), and later equivalent objects resolve to the same key
and slot. A stream the user built over the second object still reads that object when
read directly. Inside the job every read goes through the slot.

### 5.7 Two leaves with one node hash

`_refuse_shared_node_hash` (`pipeline/base.py:705`) refuses a direct capture and a
compiled slot that would take one node hash, and its message says "until source
equivalence is defined (ITL-1553)". Equivalent root sources share a capture key, so they
never reach it. A direct source and a compiled slot over an equivalent source still
would. Recommendation: keep that refusal in this issue and change its message to name
the slot model (ITL-1559) only.

### 5.8 Constant interning and the global registry

Interning stays: it makes the common case `a is b`. Correctness no longer depends on
it. PR 753's case "two Constants with different values under one given name" stays
refused, now with "their rows differ". `SourceRegistry.register` keeps its identity test
and warning: nothing in the library reads it.

## 6. Where the check runs, and the error

The check runs where `require_consistent_sources` runs today, and nowhere else:

| Moment | Call site |
|---|---|
| Capture | `pipeline/base.py:478` (`_validate_invocation`) |
| Compile | `pipeline/base.py:986` (`_compile_nodes`), `:1572` (`from_invocations`) |
| Bind | `pipeline/job.py:1319` (`_prepare_source_bindings`), slot setter `core/nodes/source_node.py:2347` |
| Template import | `pipeline/job.py:3098` |
| Load | `pipeline/job.py:3847`, `:3974` |
| Run start | `pipeline/job.py:2286` (`_prepare_run`); node runs `core/nodes/function_node.py:677`, `core/nodes/operator_node.py:2161`, `core/nodes/source_node.py:2255` |

The change in `require_consistent_sources`:

```python
if first is not source and (
    difference := source_difference(first, source)
) is not None:
    raise InconsistentSourceError(...)
```

Pairs already compared in one call are memoized by `(id(first), id(source))`.

Error text (one sentence per part, both objects named, what differs, the remedy):

> Source 'csv_v1:units.csv' has two source objects that are not equivalent, in step
> 'clean' input 1 and slot 'units': a CSVSource and a CSVSource whose file path differs
> ('/data/a/units.csv' and '/data/b/units.csv'). Build the source once and reuse the
> object, or give each its own source_id.

Other differences read, for example: "whose rows differ", "whose snapshot differs (the
file changed after the first was built)", "whose condition differs (unit == 'a' and
unit == 'b')", "a CachedSource and the source it caches (a cache is not equivalent to
its source)", "an unbound SourceProxy (bind it first)", "whose connection differs".
Values are shortened; a connection is never printed.

## 7. Test plan

New file `tests/test_pipeline/test_source_equivalence.py`, public interface, sync and
async where a run is involved. For every kind and wrapper:

- An equivalent pair is accepted at capture, compile, bind (both APIs), load, job run,
  node run and template import, and the job runs with the first object's rows.
- A non-equivalent pair is refused at each of those moments, with nothing changed, and
  the message names both kinds and the difference.
- Both orders of every pair give the same decision and name the same difference.
- Inputs with two tag and two data columns, in two arrangements (tag order, table
  layout), from `tests/test_core/operators/several_items.py`.

Per kind:

- In-memory: equal rows accepted (default and given id); `-0.0` against `0.0` refused;
  two NaNs with one payload accepted, two payloads refused; different bytes under a null
  accepted; row order refused for positional ids, accepted with key columns (per Q2);
  different `tag_only_columns`, `record_id_columns`, `hash_in_key_order` refused; a
  library value cell and a SpiralDB entry column compared without fetching; the strict
  digest computed at most once per object (counted); `Constant` with the same and
  different values under one given name.
- Readers: equal settings accepted with no row read (the reader is patched to fail if
  called after build); each setting changed alone is refused; a CSV given as two relative
  paths from two working directories is refused; a snapshot changed between two builds
  is refused; a PostgreSQL difference never prints the connection.
- Wrappers: every case of section 4, both orders.
- Restrictions: equal `where()` conditions accepted, different refused; limits.
- Drift guard: every `to_config()` key of every kind is in its record or its exclusion
  list.
- The interruption mark: a refusal leaves the job unmarked.
- Existing tests that pin the one-object refusal (`tests/test_pipeline/test_source_object_registration.py`,
  `test_source_id_conflicts.py`, `test_capture_leaves.py`, `loaded_job/test_job_template.py`,
  `tests/test_core/sources/test_spiraldb_table_source_where.py`) are rewritten: equal
  objects now pass, differing ones are refused with the new text.

Agent instructions to change, in `CLAUDE.md` and `.zed/rules` together:

- "Each source content hash belongs to one source object per pipeline or job
  (ITL-1469)." becomes: "Two source objects with one content hash in a pipeline or job
  must be equivalent (ITL-1553): `SourceProtocol.equivalence_difference`, through
  `source_consistency.source_difference`. In-memory sources compare their rows strictly,
  readers their location, read settings and snapshot without reading rows, and wrappers
  what they wrap. A cache is never equivalent to its source. Non-equivalent objects raise
  `InconsistentSourceError` naming both kinds and what differs."
- "Call where() once and reuse the resulting object. A source object conflict raises
  InconsistentSourceError before the separate restriction check" becomes: "Two `where()`
  results with equal conditions are equivalent. A source conflict raises
  `InconsistentSourceError` before the separate restriction check."
- The stopgap sentences about slots "as captured" stay or change with Q5.

A changelog fragment comes with the implementation, not with this spec.

## 8. Open questions for the developer

| # | Question | Recommendation |
|---|---|---|
| Q1 | (A) `__eq__` or (B) a named comparison? | (B), `equivalence_difference`. `__eq__` and `__hash__` stay as they are. |
| Q2 | In-memory rows with key columns: compare in key order, or as given? | Key order. No result depends on row order (ITL-1271), and `hash_in_key_order` already treats it that way. Positional ids keep the order. |
| Q3 | `PollingSource`: the decision lists it with readers. Two objects poll separately, keep their own cursors and delivered rows. Accept them on equal settings? | Refuse two `PollingSource` objects for now (equivalent only to itself). Their state cannot be compared without reading it. |
| Q4 | Two objects that read one place but hold different snapshots for a while (two caches, two `as_source()`): accept? | Accept. A run checks its sources first, so they agree within a run. Only a `head()` between runs can differ. |
| Q5 | `_require_original_bindings` (a job records new steps only while each slot holds the object it was compiled with): should an equivalent object count as the original? | Keep identity for now. It is an ITL-1559 stopgap about slots, not about rows; change it with ITL-1559. |
| Q6 | The strict digest for in-memory rows is a new hash site, used only to compare. Which class in the hash-site inventory? | Add a class "comparison only": never stored, shown or named. The alternative, a direct bitwise comparison, needs its own code for nested floats and null slots. |
| Q7 | Snapshot markers (CSV file state, Delta version, SpiralDB pinned version): compare them, or only the location? | Compare them. Two readers built before and after a change hold different rows. At run start, compare after the sources are checked (ITL-1102), so a refreshed pair passes. |
| Q8 | Timing relative to 0.4.0 | The developer's call. Nothing here moves a hash or a stored format, and it only accepts more than today, so it can land after 0.4.0 without a migration. |
