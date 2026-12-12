# ITL-1553: source equivalence replaces one source object per content hash

Status: decisions recorded (developer, 2026-12-10, section 8; second revision the same
day: pinned markers only, `PollingSource`, `Constant`, record ids); one open question,
Q11 (the PostgreSQL connecting role), with a recommendation; ready for approval. No
implementation yet. No hash, stored path, saved format or golden value moves.

## Summary

Today a pipeline or job refuses two distinct source objects with one content hash
(ITL-1469 stopgap, `require_consistent_sources` in `pipeline/source_consistency.py`).
The developer's decision SOURCE-EQUIVALENCE (2026-12-10) replaces that rule: two such
objects are accepted when they are **equivalent**, as their source kind defines it, and
refused with `InconsistentSourceError` otherwise.

The design in one place:

- A named comparison, not a new `__eq__` (decision Q1, option B). A required member of
  `SourceProtocol`, `equivalence_difference(other) -> str | None`: `None` means
  equivalent; otherwise a short text saying what differs, used in the error. Each kind
  implements its own; the framework has no special case for any kind (Q3).
- Wherever values are compared as presented to Orcapod, Orcapod's float rule applies:
  `0.0` equals `-0.0`, and NaN equals NaN.
- In-memory sources compare their rows under that rule: the ordinary `arrow_v1` table
  hash, at most once per object and only when two objects collide. Rows are compared in
  key order when the source has key columns (Q2).
- Readers compare where they read and how (location, read settings), and read no row
  and no file state. A snapshot marker counts only for a source pinned to a version (a
  SpiralDB table read at a given `asof`); a source that follows its place compares
  location and settings only, so the answer never depends on when it is asked (Q7).
- Wrappers unwrap or compare what they wrap, plus their own settings. A cache is never
  equivalent to the source it caches.
- Two distinct `PollingSource` objects are never equivalent (Q3).
- A `Constant` compares by name and values under the float rule (Q9).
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
| Slots still as captured (ITL-1559 stopgap) | `pipeline/job.py:451-471` (`_require_original_bindings`) | `is not` | identity, kept (decision Q5) |
| Prebuilt streams, another job's slots (ITL-1559 stopgaps) | `pipeline/job.py:473-524` | `id()` | identity, unchanged |
| Template import: same content hash (or same slot) needs same saved config | `pipeline/job.py:3226-3292` (`_template_source_matches`) | `to_config()` equality | **changes with the rule** where both sides hold a live source: `source_difference` (6.1); saved-config equality stays only where a side is a saved recipe with no source object |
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
| Constants (PR 753) | no interning: until this issue lands, two separately built `Constant` objects with one name in one job are refused by the one-object rule | the rule above | **changes with the rule** (3.4) |
| Tests that rely on equality | `tests/test_hashing/test_identity_chains.py:1593-1595` (`source == slot`, `hash(source) == hash(slot)`, `{source: 1}[slot]`) | `__eq__`, `__hash__` | content-hash equality |

What the survey shows:

- No code path relies on `==` between two **root sources** to decide anything. The rule
  that matters is one `is` test in `require_consistent_sources`.
- Where equality is used implicitly (DAG vertices, run dicts, operand positions), the keys
  are job nodes and slots, and they need **content-hash** equality: a bound slot equals
  its source, and equal nodes merge. That must not change.
- Graph membership was moved off `==` on purpose (`CompiledDAG`, ITL-1559).

This survey covers the uses that decide source consistency. A follow-up audit of every
equality and equivalence use in the library is
[ITL-2230](https://linear.app/metamorphic/issue/ITL-2230) (decision Q1).

## 2. Choice: `__eq__` (A) or a named comparison (B)

**Decided: (B)** (Q1), a required member of `SourceProtocol`:

```python
def equivalence_difference(self, other: SourceProtocol) -> str | None:
    """None when the two sources are equivalent; otherwise what differs."""
```

with one module helper, `source_consistency.source_difference(a, b)`, that every caller
uses. It returns `None` for `a is b` and otherwise asks `a.equivalence_difference(b)`.
What counts as equivalent is each kind's own implementation; the helper holds no rule for
any kind. Every implementation must give the same decision for `(a, b)` and `(b, a)`; the
tests check both orders of every pair.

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

### 3.1 The float rule for compared values

What counts as equivalent is each source's own implementation. Wherever an
implementation compares values as they are presented to Orcapod (an in-memory source's
rows, a `Constant`'s values, a condition), it uses Orcapod's float rule: `0.0` equals `-0.0`,
and every NaN equals every NaN. This is the rule `arrow_v1` hashing and Polars matching
already apply (`docs/reference/hashing.md`, section 9). There is no strict, bit-for-bit
comparison of rows.

The Python-value form of the rule lives today inside `Condition`'s equality
(`types/condition.py`). PR 753 moves it to a shared helper that `Condition` and
`Constant` both use; this issue uses the same helper wherever it compares Python values,
and never a second copy.

### 3.2 What every kind compares first

`RootSource` provides a helper with the shared part, and each kind's
`equivalence_difference` calls it before its own record. Wrappers implement the method
their own way (3.5).

1. Same class and same `SOURCE_VERSION`. A cross-class pair is decided only by the
   wrapper rules (3.5). Two unrelated kinds cannot collide: the kind part of the source
   id is in the content hash.
2. Same data context key.
3. Same restriction: `condition` (the `Condition` value equality, already defined) and
   `row_limit`.
4. The kind's own record (3.3, 3.4), compared field by field in a fixed order; a pinned
   version, where the kind has one, is a field of that record. The first differing
   field is the difference.

Source id, Arrow schema and key columns are not compared again. The check runs only when
the content hashes are equal, and the content hash covers them.

A test guards the records against drift: every key a kind's `to_config()` writes must be
either in its equivalence record or on that kind's short exclusion list (for example
`batch_rows`, which changes how rows travel, not which rows).

### 3.3 Readers: location and read settings, no row read

A reader either follows its place (each run takes in what the place holds then) or is
pinned to a version. Only a pinned version is compared beyond location and settings
(decision Q7):

- **A source that follows its place** compares location and read settings only. Nothing
  it holds from its last read (rows, a file's size and modification time, a table
  version it loaded) is compared, and nothing is read for the comparison. The answer is
  then the same whenever it is asked: at capture, at bind and at run start.
- **A source pinned to a version** compares the pinned version as one of its settings.
  Today that is a `SpiralDBTableSource` built with `asof`. `DeltaTableSource` takes no
  version argument and always follows its table; a version argument added later is
  compared the same way.

| Kind | Compared | Pinned version | Never read | Cost |
|---|---|---|---|---|
| `CSVSource` | resolved file path (`_access_path`, the path pinned at build, never the text as given); declared `schema` (exact Arrow schema, metadata included) or none; `tag_columns`; `tag_only_columns`; `record_id_columns` | none: follows its file | file contents, file state | O(1) |
| `DeltaTableSource` | resolved path or URI; `tag_columns`; `tag_only_columns`; `record_id_columns` | none: follows its table (no version argument today) | table files, the Delta log | O(1) |
| `SQLiteTableSource` | resolved database path; table name; `tag_columns`; `tag_only_columns`; `record_id_columns` | none: follows its table | the database, held rows | O(1) |
| `PostgreSQLTableSource` | the server the connection reached (host, port, database; the same normalisation as its default name); the role the connection logged in as (libpq's `user`, read from the connection's own description, no query; proposed, Q11); schema and table; tag, tag-only and key columns | none: follows its table | the database, passwords and other credentials, held rows | O(1) |
| `DBTableSource` (generic connector) | connector configuration; table name; tag, tag-only and key columns | none: follows its table | the database, held rows | O(1) |
| `SpiralDBTableSource` | project, dataset, table name, table id, overrides; `tags_as_data`; tag, tag-only and key columns; `max_rows`; condition and limit (3.2) | the given `asof` (`None` when not given: it follows its table, and the version it loaded at build is not compared) | rows | O(1) |
| `PollingSource` | nothing: two distinct objects are never equivalent (decision Q3) | none | nothing is polled; the cursor is not used | O(1) |

Two followers of one place can hold different rows for a while (one built before the
place changed, one after). They are accepted, as the "briefly" cases of section 4
(decision Q4): a run checks its sources for new data first (ITL-1102), so within a run
both take in the same state.

`PollingSource` implements its own `equivalence_difference`: `None` for itself, and for
any other object "two PollingSource objects poll separately". Its cursor is not
consulted. This is the kind's own rule, not a framework case.

No connection string, password or credential ever appears in an error text. A difference
in connection settings is reported as "the connection differs".

**The connecting role (PostgreSQL; open question Q11).** One table can show different
rows to different roles (row-level security, a view or grant per role). Two
`PostgreSQLTableSource` objects at one server and table, logged in as two roles, then
share one content hash (the role is in neither the source id nor the schema) yet read
different rows, and a job would read the first one's rows for both. Recommendation:
compare the role the connection logged in as (libpq reports it with host and port, so
nothing is queried) and refuse a pair whose roles differ, with "whose connection
differs" and no role name or other connection text. Limits, stated rather than
handled: a role changed inside the session (`SET ROLE`, `SET SESSION AUTHORIZATION`) on a
connection the user passed in is not seen, and a policy reading a session setting is not
compared. A generic `DBTableSource` connector compares the role only if its connector
configuration names one; a connector that cannot say compares what it can, and the
limit is documented beside it. SQLite has no roles. Alternative (not recommended): treat
two roles as equivalent and document that the job reads the first object's rows.

### 3.4 In-memory sources: rows under the float rule

Kinds: `ArrowTableSource`, `DictSource`, `ListSource`, `DataFrameSource`. Each holds an
Arrow table (directly or through its internal `ArrowTableSource`). Compared:

- `tag_columns`, `tag_only_columns`, `record_id_columns`, `hash_in_key_order`;
  `ListSource`'s name; then
- the held rows.

**Rows.** Two tables hold the same rows when they have the same Arrow schema and the
same `arrow_v1` table hash (`StarfixArrowHasher.hash_table`, through
`hashing/starfix_digest.py`, which passes the float options on every call):

- `0.0` equals `-0.0`, and every NaN equals every NaN, as in every table Orcapod hashes.
- A null equals a null. The bytes under a null slot do not count.
- A library value cell (an array, a data frame) enters as `hash_table` takes it: by its
  value hash, which stays strict (the float rule does not reach inside a library value,
  as in hashing).
- A SpiralDB entry reference enters as its stored reference. Nothing is fetched.

An equivalent direct comparison (Arrow equality with the float rule applied) is allowed
in place of the hash if it gives exactly the same answer; the hash is the default
because it already exists and is the rule the default source id uses.

**Row order** (decision Q2). A source without key columns names rows by position, so the
order counts: the table is hashed as held. A source with key columns is hashed in key
order (`arrow_utils.key_row_order`), because no result may depend on the order of its
rows (ITL-1271).

**Cost.**

1. Cheap checks first: schema, row count, settings.
2. Shortcut: two sources with default ids already have equal `arrow_v1` hashes of their
   rows (the default id is that hash, in the order given or in key order with
   `hash_in_key_order`), and equal content hashes mean equal ids. Rows hashed in the
   order given and equal are equal in key order too. Nothing more is read.
3. Otherwise (a given id, which hashes nothing; PR 747 defers that hash), one `arrow_v1`
   hash per object, in the order the source's key columns decide, computed lazily and
   memoized on the source object. It runs only when two objects collide, at most once
   per object. A third colliding object reuses the first two.

The digest is used only for this comparison: it enters no record and is never stored,
shown or put into a name. The hash-site inventory gets a new class for it (decision Q6;
section 9).

**`Constant`** (PR 753, being reworked). A `Constant` is always named,
`Constant(name, **values)`, and its source id is `constant_v1:<name>`. Its record id is
an opaque identifier string, like every record id: it is never treated as a hash of
anything, whatever it is derived from. There is no interning. Until this issue lands,
two separately built `Constant` objects with one name in one job are refused by the
one-object rule (build it once and reuse the object). Under this issue a `Constant`
compares by name and values: two objects with one name are equivalent when their values
are equal under Orcapod's float rule (3.1): `-0.0` equals `0.0`, NaN equals NaN, and
equal infinities are equal. Different values under one name are refused, "whose values
differ".

### 3.5 Wrappers

| Wrapper | Rule | Pinned version |
|---|---|---|
| `CachedSource` vs `CachedSource` | Equivalent when the wrapped sources are equivalent (recursively) **and** the cache database is the same (same object, or equal database configuration) **and** the resolved cache table path is the same (`cache_path`, `cache_path_prefix`, `cache_path_given`). | none of its own: follows its cache table; the wrapped source's settings (a pinned version included) through the recursion |
| `CachedSource` vs a plain source (its own or any other) | Never equivalent. A cache can present rows its source no longer has, and lack rows the source has gained. | none |
| `SourceProxy`, bound | Compares its delegate in its place, on either side of the pair. | the delegate's |
| `SourceProxy`, unbound | Equivalent to nothing but itself. It has no rows; the error says to bind it. | none |
| `DerivedSource` over a job node (`node.as_source()`, `stored_source()`) | Same origin (the same node object, or the same stored scope: job path, node content hash, database location), same `record_id_columns`, same given source name. | none: follows the node's stored results; the origin time it last read (`_origin_seen`) is not compared |
| `DerivedSource(tags_as_data=...)` over a source | Origins equivalent (recursively), same sorted mapping, same `record_id_columns`, same given source name. | the origin's, through the recursion; `_origin_seen` is not compared |
| A restricted source (`where()`, `limit`) | The unrestricted rules, plus condition and limit (3.2). Two `where()` calls with equal conditions give equivalent objects. | the unrestricted kind's |
| `Constant` | 3.4. | none: it cannot drift |

The in-memory kinds and `Constant` cannot drift (their rows are fixed at build): they
compare their rows or values (3.4) and have no pinned version.

## 4. The ITL-1553 wrapper cases

| Case | Decision | Can the two hold different rows? | Consequence |
|---|---|---|---|
| A source and a `CachedSource` over it | Refused | Yes: the cache keeps rows the source dropped, and misses new ones until it is read | A job must read one of them. The error names both kinds and says "a cache is not equivalent to the source it caches". |
| Two `CachedSource` over one source, same database and path | Accepted | Briefly: each object holds the rows it last read. Both read one cache table, and each re-reads when the wrapped source's modified time moves. | The job reads through the first object. |
| Two `CachedSource` over one source, different databases or paths | Refused | Yes: two tables | Error names "cache database" or "cache path". |
| Cache over cache, vs the inner cache | Refused | Yes, as for a cache and its source | |
| Two identical cache-over-cache stacks | Accepted | As for two caches | Recursive rule. |
| Two `node.as_source()` (or `stored_source()`) on one node | Accepted | Briefly: two snapshots. Each re-reads when the node's modified time moves (the wrapper rule in CLAUDE.md). | The job reads through the first object. |
| Two `DerivedSource` with equal arguments | Accepted (job node: as above; `tags_as_data`: origins equivalent) | As above | |
| A source and a `SourceProxy` restored for it, proxy bound to it or to an equivalent source | Accepted | No: the proxy reads through its delegate | |
| A source and an unbound `SourceProxy` | Refused | The proxy has no rows | Error: bind the proxy. |
| A cache and a proxy restored for the cache | As for two caches, through the delegate | | |

The "briefly" cases are accepted (decision Q4): both objects read the same place and
catch up at the same signal. The same holds for two followers of one place (3.3): two
CSV, Delta or database table sources of one place, or a SpiralDB table without `asof`. A run checks its sources first (ITL-1102), so within a run
they agree. A `head()` between runs may show the older snapshot of one of them. The
`CachedSource` freshness check guarantees nothing for two caches sharing one table
(ITL-1143); that limit is unchanged here.

## 5. Interactions

### 5.1 ITL-1559 stopgaps

Unchanged. Another job's slots and nodes are refused, prebuilt streams over slots are
refused, and binding independence and cycle checks run as before. They compare by
identity and ask about graph structure, not about rows. Equivalence only answers "may
these two objects share one content hash".

`_require_original_bindings` (a job records new steps only while each slot holds the
object it was compiled with) keeps its identity test (decision Q5). Whether an
equivalent object should count as the original is
[ITL-2231](https://linear.app/metamorphic/issue/ITL-2231).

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
`_mark_interrupted`. A refusal leaves no mark. The row-hash memo lives on the source
object, not on the job, so an interruption cannot leave it half written.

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
would. This issue keeps that refusal and changes its message to name the slot model
(ITL-1559) only.

### 5.8 Constants and the global registry

There is no `Constant` interning (PR 753). Until this issue lands, two separately built
`Constant` objects with one name in one job are refused by the one-object rule. Under
this issue they are accepted when their values are equal under the float rule, and
refused with "whose values differ" otherwise. `SourceRegistry.register` keeps its identity test and warning:
nothing in the library reads it.

## 6. Where the check runs, and the error

The check runs where `require_consistent_sources` runs today, and nowhere else:

| Moment | Call site |
|---|---|
| Capture | `pipeline/base.py:478` (`_validate_invocation`) |
| Compile | `pipeline/base.py:986` (`_compile_nodes`), `:1572` (`from_invocations`) |
| Bind | `pipeline/job.py:1319` (`_prepare_source_bindings`), slot setter `core/nodes/source_node.py:2347` |
| Template import | `pipeline/job.py:3098`; the same-hash and same-slot comparisons of `_template_source_matches` (`pipeline/job.py:3226-3292`, 6.1) |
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

### 6.1 Template import compares live sources by equivalence

Template import (`_template_source_matches`) refuses, before the call at
`pipeline/job.py:3098`, an incoming slot whose source has the content hash of an
existing slot's source (or the same slot name) but a different saved configuration
(`to_config()` equality). Kept as it is, that check would refuse pairs this rule
accepts: two `CSVSource` objects over one file, one given a relative path and one an
absolute path, have one resolved path (3.3) but two saved configurations, since the
configuration keeps the path as given. Two in-memory sources with one given id and equal
rows are another case. So:

- Where both sides hold a live source object, the comparison is
  `source_difference(existing, incoming)`; a difference is reported with the section 6
  wording. For the same-slot match, the content hash and the slot's node hash are still
  compared as today, and the saved-configuration equality is replaced by equivalence.
- Where either side is only a saved recipe (a slot whose source was not opened, so no
  source object exists), configuration equality stays: there is nothing to ask for its
  equivalence. Two saved recipes that differ only in the spelling of an equivalent
  location are then refused until the source is opened; this is stated, not handled.

Error text (one sentence per part, both objects named, what differs, the remedy):

> Source 'csv_v1:units.csv' has two source objects that are not equivalent, in step
> 'clean' input 1 and slot 'units': a CSVSource and a CSVSource whose file path differs
> ('/data/a/units.csv' and '/data/b/units.csv'). Build the source once and reuse the
> object, or give each its own source_id.

Other differences read, for example: "whose rows differ", "whose values differ",
"whose pinned version differs (asof 1700000000000000 and 1700000500000000)", "whose condition
differs (unit == 'a' and unit == 'b')", "a CachedSource and the source it caches (a
cache is not equivalent to its source)", "an unbound SourceProxy (bind it first)",
"two PollingSource objects poll separately", "whose connection differs". Values are shortened; a connection is never printed.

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

- In-memory (default and given id): equal rows accepted; `-0.0` against `0.0` accepted;
  NaNs with different payloads accepted; a float that differs otherwise refused;
  different bytes under a null accepted; row order refused for positional ids, accepted
  with key columns; different `tag_only_columns`, `record_id_columns`,
  `hash_in_key_order` refused; a library value cell compared by its value hash (an array
  holding `-0.0` against one holding `0.0` refused: the float rule does not reach inside
  a library value); a SpiralDB entry column compared without fetching; the row hash
  computed at most once per object and not at all for two default ids (counted).
- `Constant`: one name, equal values accepted (two separately built objects, no
  interning); `-0.0` against `0.0`, NaN against NaN and equal infinities accepted;
  different values refused.
- Readers: equal settings accepted with no row read and no file state read (the reader
  and the file-state helper are patched to fail if called after build); each setting
  changed alone is refused; a CSV given as two relative paths from two working
  directories is refused; a CSV given once as a relative and once as an absolute path
  to one file is accepted, at template import too (6.1).
- PostgreSQL (as Q11 decides; recommended): one server and table logged in as two roles
  refused, with "whose connection differs" and no role name in the text; one role
  accepted (PostgreSQL test job).
- Followers give the same answer whenever asked: a CSV file, a Delta table and a SQLite
  table changed between two builds of one place are accepted at capture, at bind and at
  run start alike, without reading the place for the check, and the run reads one state.
- Pinned versions: two SpiralDB sources with different `asof` refused; one with `asof`
  and one without refused; two without `asof` built before and after a write accepted.
- `PollingSource`: one object accepted; two objects with equal settings refused, with the
  kind's own message; nothing polled and the cursor not read.
- Wrappers: every case of section 4, both orders; two caches or two `as_source()` built
  before and after the origin changed accepted, with `_origin_seen` not compared.
- Restrictions: equal `where()` conditions accepted, different refused; limits.
- Drift guard: every `to_config()` key of every kind is in its record or its exclusion
  list.
- The interruption mark: a refusal leaves the job unmarked.
- The hash-site inventory test (`tests/test_hashing/test_hash_site_inventory.py`) passes
  with the new call site listed.
- Existing tests that pin the one-object refusal (`tests/test_pipeline/test_source_object_registration.py`,
  `test_source_id_conflicts.py`, `test_capture_leaves.py`, `loaded_job/test_job_template.py`,
  `tests/test_core/sources/test_spiraldb_table_source_where.py`) are rewritten: equivalent
  objects now pass, differing ones are refused with the new text.

## 8. Decisions

Developer, 2026-12-10.

| # | Question | Decision | Consequence |
|---|---|---|---|
| Q1 | (A) `__eq__` or (B) a named comparison? | (B), a named comparison. | `SourceProtocol.equivalence_difference`, through `source_consistency.source_difference` (section 2). `__eq__` and `__hash__` stay as they are. A follow-up audit of every equality and equivalence use is [ITL-2230](https://linear.app/metamorphic/issue/ITL-2230). |
| Q2 | In-memory rows with key columns: compare in key order, or as given? | Key order. | A source with key columns hashes its rows in key order for the comparison; positional ids keep the order (3.4). |
| Q3 | `PollingSource`: accept two objects on equal settings? | No. The cursor is not used; two distinct objects are not equivalent. No framework special case: `PollingSource` implements this as its own equivalence. | The method is each kind's own; `source_difference` holds no per-kind rule (section 2, 3.3). |
| Q4 | Two objects that read one place but hold different snapshots for a while (two caches, two `as_source()`): accept? | Accepted. | The same holds for two followers of one place (CSV, Delta, database tables, SpiralDB without `asof`; 3.3). Within a run they agree; a `head()` between runs may differ (section 4). |
| Q5 | Should an equivalent object count as the original in `_require_original_bindings`? | Keep identity. | Unchanged in this issue; re-evaluation is [ITL-2231](https://linear.app/metamorphic/issue/ITL-2231) (5.1). |
| Q6 | Which hash-site inventory class for the in-memory row digest? | A comparison-only digest enters no record; the class "comparison only" is fine. | The digest is the ordinary `arrow_v1` table hash (decision FLOAT); its new call site is listed under the new class "comparison only" (section 9, step 6). |
| Q7 | Snapshot markers: compare them, or only the location? | A snapshot marker counts only for a source pinned to a version (Delta or SpiralDB at a fixed version or `asof`). Sources that follow their place (CSV, latest-state database tables, caches, `as_source()` / `stored_source()`) compare location and settings only, so the answer never depends on when it is asked (capture or run start). | No row reads and no file-state reads for the comparison. Today the one pinned kind is a SpiralDB table with `asof`; Delta has no version argument (3.3, 3.5). Followers of one place that hold different rows for a while are accepted as in Q4. |
| Q8 | Timing relative to 0.4.0 | Implementation follows approval of this spec. The aim is before 0.4.0, not a hard limit. | Nothing here moves a hash or a stored format, and it only accepts more than today, so it can also land after 0.4.0 without a migration. |
| Q9 | `Constant` (PR 753, reworked) | No interning. Until this issue lands, two separately built `Constant` objects with one name in one job are refused (build once, reuse). Under this issue a `Constant` compares by name and values under Orcapod's float rule. | `-0.0` equals `0.0` and NaN equals NaN in a `Constant`'s values (3.4, 5.8). |
| Q10 | Record ids | A record id is an opaque identifier string, never treated as a hash of anything, whatever it is derived from (wording in CLAUDE.md, PR 753). | No comparison reads meaning into a record id, and no sentence of this spec calls one a hash (3.4). |
| Q11 | **Open.** PostgreSQL: is the role the connection logged in as part of the compared settings? | Recommended: yes; refuse two roles, never print the role (3.3). | Not decided; implementation follows the recommendation unless the developer decides otherwise. |
| FLOAT | Strict bit-for-bit rows (the first draft's 3.3)? | Overridden. What counts as equivalent is each source's own implementation, but wherever values are compared as presented to Orcapod, `0.0 == -0.0` and NaN == NaN. | In-memory rows are compared with the ordinary `arrow_v1` table hash (or an equivalent compare); there is no strict digest (3.1, 3.4). `Constant` (PR 753) compares its values with the shared float rule moved out of `Condition` (Q9). |

## 9. Implementation plan

One PR on the issue's branch, after this spec is approved. Each step lands with its
tests; the gates are ruff check, ruff format, basedpyright (exit code 0), the changelog
fragment check and the design-issues check.

1. **Protocol and helper.** Add `equivalence_difference(other) -> str | None` to
   `SourceProtocol` (required; every kind implements it). Add
   `source_consistency.source_difference(a, b)`: `None` for `a is b`, otherwise
   `a.equivalence_difference(b)`. Add the `RootSource` helper for 3.2 (class and
   version, data context, condition and limit).
2. **Float rule helper.** Reuse the Python-value float equality PR 753 moves out of
   `Condition`. If this PR lands first, move it here instead (one module, used by
   `Condition`, `Constant` and the equivalence code); never a second copy.
3. **In-memory kinds.** `ArrowTableSource` implements 3.4 (settings, default-id
   shortcut, memoized `arrow_v1` hash in key order or as held, through
   `hashing/starfix_digest.py`); `DictSource`, `ListSource` and `DataFrameSource`
   delegate to their internal `ArrowTableSource` and add their own settings
   (`ListSource`'s name). `Constant` compares name and values under the float rule.
4. **Readers.** `CSVSource`, `DeltaTableSource`, `DBTableSource` (and its SQLite and
   PostgreSQL subclasses) compare location and read settings only (3.3), with no row,
   file-state or version read (PostgreSQL adds the connecting role, as Q11 decides); `SpiralDBTableSource` adds its given `asof` (the one
   pinned version today), never the version it loaded; `PollingSource` returns `None`
   only for itself and never reads its cursor.
5. **Wrappers.** `CachedSource`, `SourceProxy` and `DerivedSource` implement 3.5
   (location and settings, never `_origin_seen`); a
   plain kind's method returns "a cache is not equivalent to its source" or delegates
   through a bound proxy, so both orders agree.
6. **The rule.** Replace `first is not source` in `require_consistent_sources` with the
   section 6 condition; in `_template_source_matches` compare live sources with
   `source_difference` instead of saved configurations (6.1); memoize pairs per call, and word `InconsistentSourceError` as in
   section 6 (both kinds, what differs, remedy; no connection text). Change the
   `_refuse_shared_node_hash` message (5.7). Drop the "Call where() once" remedy (5.2).
7. **Hash-site inventory.** In `docs/reference/hashing.md`, add the class
   "comparison only" to the class table (a digest used only to decide whether two
   objects are equal: never stored, shown, named or hashed, and in no record) and a row
   for the new call site: input, the in-memory source's held table (in key order when it
   has key columns); algorithm, `StarfixArrowHasher.hash_table`, `arrow_v1`, float rule
   on; class, comparison only (source equivalence); code, the in-memory equivalence
   method. Update `tests/test_hashing/test_hash_site_inventory.py` expectations if it
   lists call sites by name.
8. **Tests.** Section 7, in `tests/test_pipeline/test_source_equivalence.py`, plus the
   rewrites of the existing tests that pin the one-object refusal.
9. **Agent instructions** (`CLAUDE.md` and `.zed/rules` together):
   - "Each source content hash belongs to one source object per pipeline or job
     (ITL-1469)." becomes: "Two source objects with one content hash in a pipeline or job
     must be equivalent (ITL-1553): `SourceProtocol.equivalence_difference`, through
     `source_consistency.source_difference`; each kind defines its own. Values are
     compared under the float rule (0.0 equals -0.0, NaN equals NaN): in-memory sources
     by the `arrow_v1` hash of their rows (key order with key columns), a `Constant` by
     name and values, readers by location and read settings without reading rows or file
     state (a pinned version, such as a SpiralDB `asof`, is a setting; a follower's
     loaded state never counts), wrappers by what they wrap. A cache is never equivalent
     to its source; two `PollingSource` objects never are. Non-equivalent objects raise `InconsistentSourceError` naming both kinds
     and what differs."
   - "Call where() once and reuse the resulting object. A source object conflict raises
     InconsistentSourceError before the separate restriction check" becomes: "Two
     `where()` results with equal conditions are equivalent. A source conflict raises
     `InconsistentSourceError` before the separate restriction check."
   - The stopgap sentences about slots "as captured" stay (Q5, ITL-2231).
10. **Changelog fragment** `changelog.d/ITL-1553.md`: `### Changed` (equivalent source
    objects with one content hash are accepted; what equivalence means per kind; the new
    error text).

Targeted test runs for the implementation: `tests/test_pipeline/`,
`tests/test_core/sources/`, `tests/test_hashing/test_hash_site_inventory.py`,
`tests/test_hashing/test_identity_chains.py`, one pytest process at a time.
