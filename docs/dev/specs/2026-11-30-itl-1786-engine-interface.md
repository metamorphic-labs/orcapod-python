# An engine interface for storage backends (ITL-1786)

Status: design investigation, for the developer's decision. No library code.
Related: ITL-1768 (SpiralDB source reads: key ranges, column projection).

## 1. The question

Orcapod computes its operations (join, select, filter, group, function application) in
Arrow, and gives Polars only prepared keys and row numbers where it matches, groups or
orders rows. A storage backend such as SpiralDB can do some of this faster: read only the
columns that are needed, apply a predicate or a key range inside the scan, stop at a limit,
and possibly join or aggregate near the data. Is there one interface through which the
backend can still do its part (nearly) optimally, while Orcapod keeps its rules? Is a Polars
`LazyFrame` that interface?

Short answer: **a layered interface, built on Orcapod's own vocabulary, not a Polars
`LazyFrame`.** Layer 1 (scan pushdown: columns, a `Condition`, key ranges, a limit) is
worth building now and gives most of the benefit for a keyed SpiralDB table. Layer 2 (a
"match kernel" that lets a backend decide which rows match or group, while Orcapod takes
every value from Arrow) generalizes what `Join`, `SemiJoin` and `GroupBy` already do with
Polars, and is worth building when a backend can do it better. Layer 3 (whole-plan
delegation, through Substrait or SQL) is not recommended yet. Sections 5 to 7 give the
reasons.

## 2. Two levels

1. **Scan pushdown.** The source reads less: a projection (only some columns), a predicate
   (rows that satisfy a condition), key ranges (rows whose primary key falls in some ranges,
   or matches a set of keys), a limit. Nothing about the result changes: the rows and values
   are exactly those Orcapod would have computed by reading everything and then applying the
   same filter and selection itself. Only fewer bytes travel.
2. **Whole-plan delegation.** The backend runs operators: filters, selects, joins, grouping,
   possibly function application. The backend produces rows Orcapod did not compute.

The levels differ in what can go wrong. A pushed-down scan returns a subset of the source's
own rows, with the source's own values: what remains to check is whether the subset is the
right one (the predicate's semantics). A delegated plan returns new rows: every rule about
types, order, provenance and values must be re-established on the backend's side.

## 3. What Orcapod's rules require of any engine

From CLAUDE.md and recent decisions:

| # | Rule | What an engine must do |
|---|---|---|
| C1 | Values bit for bit | Every output value is an input value, untouched. Join, SemiJoin, MergeJoin, GroupBy and stored-result reads were moved off Polars round trips for this reason (ITL-1248, ITL-1281, ITL-1284). |
| C2 | Arrow types never widened; large variants only | No `int8` to `int64`, no `date64` to `timestamp`, no dropped non-null flag at any depth, no dropped extension (logical type) metadata. |
| C3 | Order never counts, except where given | No result depends on the order of input rows, columns, or set-like arguments; the engine's internal order cannot leak into a hash or stored value. |
| C4 | Provenance carried exactly | System tags, source-info tokens (with their pipeline-determined Arrow types), record ids and the three row ids are built by Orcapod's own code (`core/row_ids.py`, `stream_builder`, `fold_system_tag_values`). |
| C5 | The Arrow schema is never computed | The output schema is derived from the input schemas; a pushdown cannot be needed to know a type. |
| C6 | Sync and async equivalence | Both paths yield the same rows. |
| C7 | Hashing over Arrow data | Hashes are taken by starfix over the Arrow tables Orcapod builds (`hashing/starfix_digest.py`). |
| C8 | Matching semantics | `0.0` equals `-0.0`, NaN equals NaN, a null key matches nothing (Join), null equals null (Rejoin); `Filter` uses Kleene logic and Orcapod's float rule (`filter_mask`). |
| C9 | Identity independent of the engine | No content, pipeline or node hash, stored path, record id or source id may depend on which engine ran, or how much was pushed down. |
| C10 | A fallback | When the backend cannot do a part, Orcapod does it, with the same result. |

## 4. What the candidates offer

### 4.1 What the SpiralDB SDK can execute (spiral-sdk 0.16.74, read from the installed package)

- **Keyed tables** (`KeyedTable.scan`, what `SpiralDBTableSource` reads): `columns` (top-level
  projection), `projection` (named expressions), `filter` (an expression: `eq`, `not_eq`,
  `gt`, `gte`, `lt`, `lte`, `and_`, `or_`, `not_`, `is_null`, `is_not_null`, `case_when`,
  arithmetic, `cast`, registered `call`s), `limit`, `key_ranges` (each a start and end
  `KeyBound`: a full key or a key prefix as typed literals, inclusive or not; "replays ranges
  in supplied order and retains overlaps"), `batch_aligned` (one batch per range). Rows come
  in primary-key order within each range. `schema()` plans a scan and reads no rows.
- **Plain tables** (`Table.scan`) also take `top_k`, `aggregate` (`count`, `sum`, `min`,
  `max`, `histogram` per group; at most `max_groups`, 1,000 by default, up to 100,000;
  overflow folds into one row), `row_ids` ranges and per-split `column_bounds`. "A filter the
  scan cannot enforce exactly fails here, before any row is read": the SDK states exactness.
  Keyed tables do not offer `aggregate` or `top_k`.
- **No join in the scan API.** `spiral.sql` is DataFusion SQL over Spiral tables, through an
  ADBC driver (`spiral.sql.adbc`, `spiral.sql.adbc.dbapi`), with SPQL functions: joins and
  aggregation are available there, as SQL.
- **What Orcapod uses today** (`databases/spiraldb_connector.py`, `scan_batches`): `filter`
  built from the source's `Condition` (equalities, and ranges of integer, timestamp and date
  columns) and `limit`. It passes no `columns` and no `key_ranges` (ITL-1768); a `float16`
  equality is applied locally, after the scan, and then the limit is applied locally too;
  a `float32` equality with no exact `float32` value returns no rows without reading.
  Restrictions refuse `-0.0` and NaN equality for now, because SpiralDB matches floats by
  their bits (C8).

So for a keyed SpiralDB table the backend can do, exactly: projection, a conjunction of
equalities and ranges, a key prefix plus a range, a set of keys (as point ranges), and a
limit. That is all of level 1. Level 2 is reachable only through its SQL engine.

### 4.2 Polars `LazyFrame` (with `register_io_source`)

`polars.io.plugins.register_io_source(io_source, schema=...)` builds a `LazyFrame` over a
Python generator that receives `with_columns` (projection), `predicate` (a Polars `Expr`),
`n_rows` (a limit) and a batch-size hint, and yields Polars `DataFrame`s. The API is marked
unstable. Measured against the criteria (evidence: `docs/dev/scripts/itl_1786_polars_round_trip.py`,
run on the locked Polars 1.41.2 and pyarrow 23.0.1):

- **C1, C2 fail at the boundary.** The generator must yield Polars frames, so every batch
  crosses Arrow to Polars at the source, before any operator. On that crossing:
  a `date64` value off midnight comes back as a `timestamp[ms]` (type and value change);
  a non-null top-level field and a non-null list item lose their flag; a `map` becomes a
  list of structs; an Orcapod logical (extension) type comes back as its storage, without
  its identifier; a `decimal256` makes Polars panic (`operator does not support primitive
  Int256`), which a caller cannot handle. These are exactly the reasons ITL-1284 took
  values off Polars. `arrow_keys.polars_ready` can prepare keys for Polars, but a
  `LazyFrame` plan carries every column, not only keys.
- **C8 differs.** A plain Polars join matches `-0.0` with `0.0` (as Orcapod does) but NaN
  with no NaN (Orcapod's Join matches NaN; `polars_key_frame` prepares keys so that it
  does). A predicate written as a Polars `Expr` follows Polars' semantics, not
  `filter_mask`'s (Kleene logic, the float rule, a literal compared in the column's type).
- **Pushdown reaches the source only as a Polars `Expr`.** The source must translate a
  Polars expression into the backend's (SpiralDB expressions, SQL), with no statement of
  which parts it enforced exactly; Polars re-applies the predicate after the source, so a
  partial translation is safe, but the translation itself is a second predicate language
  to keep equivalent with `Condition`.
- **C3, C4.** The optimizer is free to reorder, prune and fuse. Provenance columns would be
  ordinary columns in the plan, which projection pushdown may prune when no later step names
  them; the row order of a Polars join depends on input sizes (noted for Rejoin in CLAUDE.md).
- **What it is good for:** what it is already used for, a match and sort engine over prepared
  keys and row numbers.

Verdict: **not the common denominator.** It would bring back the value changes the project
just removed, and adds a predicate language beside `Condition`.

### 4.3 The others

| Candidate | Level 1 (scan pushdown) | Level 2/3 | Against the criteria |
|---|---|---|---|
| PyArrow Dataset and Acero | `pc.Expression` filters and projection for Arrow-native formats (Parquet, Delta through `deltalake`); a custom backend cannot be plugged in from Python with pushdown (a dataset over a `RecordBatchReader` is read once, unfiltered at the source). | Acero has hash join, aggregation, order-by; join output order unspecified; limited key types. | Arrow-native types (C1, C2 hold). Expressions follow Arrow/IEEE semantics (NaN never equal), not C8. Good vocabulary for the Delta source; not a plug-in point for SpiralDB. |
| Substrait | A serialized plan (read relation with projection, filter, fetch). | Whole plans; consumers: DuckDB, DataFusion, Acero. | Portable, but semantics (float equality, null handling, type extensions) are the consumer's; no SpiralDB consumer; Orcapod's logical types would need Substrait type extensions. The right format for level 3, if ever. |
| Ibis | Compiles a dataframe expression to a backend (SQL, DuckDB, Polars, DataFusion). | Whole plans. | A new dependency with its own type system between Arrow and the backend (extension metadata, `date64`, nested non-null flags not preserved through it); output via `to_pyarrow`. Not a fit for the core. |
| Narwhals | None: a compatibility layer over dataframe libraries. | Delegates to whichever library it wraps. | Solves "one API over pandas/Polars/pyarrow", not "push work into a store". Not relevant. |
| DataFusion table providers | `TableProvider.scan(projection, filters, limit)` with **per-filter pushdown classification: Exact, Inexact, Unsupported**; providers can be written in Rust, or exposed to Python through FFI. | Full SQL / DataFrame plans; spiral-sdk already embeds DataFusion for SQL. | Arrow-native (C1, C2 hold for `date64`, `decimal256`, large types; extension types depending on the version). Float equality is IEEE in SQL (C8 differs); output order unspecified (C3 needs care). Its pushdown contract is the model to copy (section 5). |
| DuckDB | Projection and filter pushdown into Arrow scans (datasets, readers). | Whole plans in SQL. | Types change on the way through (large variants and extension types are not kept; decimals limited to 38 digits; `map` and nested non-null flags). Useful for users, not as Orcapod's engine. |

## 5. Recommendation: a layered interface in Orcapod's vocabulary

### 5.1 Layer 1, scan pushdown (build now)

**The interface.** A source that can read less implements one method on a protocol (the
protocols are internal: extend them with required methods, no optional capability probing):

```text
ScanRequest:
    columns:     frozenset of column names to return (the key columns are always read)
    condition:   orcapod.types.Condition (the class Filter and restrictions already use)
    key_ranges:  canonical key ranges or a key set (sorted, overlaps merged)
    limit:       int | None (only when nothing is left for Orcapod to apply)

source.plan_scan(request) -> ScanPlan:
    pushed:      the terms of `condition` the backend enforces EXACTLY, and whether
                 columns, key_ranges and limit were taken
    residual:    the terms Orcapod applies itself, with `filter_mask`
source.scan(plan) -> record batches (sync) / async iterator (async)
```

- **One predicate language, Orcapod's `Condition`.** It already has canonical form, value
  equality, `text()` and config, is what `Filter` takes (identity: its canonical form), and
  is what the SpiralDB connector already translates (`_scan_terms`, `_literal`,
  `_range_predicate`). No Polars `Expr`, no SQL string, no Substrait inside Orcapod.
- **The backend decides what it can do; Orcapod decides what to ask.** The planner (section
  5.4) builds the request from the logical graph. The source answers per term with
  DataFusion's classification reduced to two values: *exact* (pushed) or *not pushed*
  (residual). There is no "inexact": a term is either enforced with Orcapod's semantics or
  applied again by Orcapod. The answer is decided from the term and the column's Arrow type
  only, never by trying (fail closed: a type or operator the source does not list is
  residual). SpiralDB examples: an integer, string, date or timestamp equality or range is
  exact; a float equality is exact only for a value that is neither `-0.0` nor NaN and is
  exactly representable at the column's width; a `float16` term is residual; a null test is
  exact only after a check that SpiralDB's `is_null` agrees with Arrow validity.
- **Limit only without residual.** A limit is pushed only when every term is exact, as the
  connector already does for `float16`. Otherwise the limit is applied by Orcapod after the
  residual.
- **Key ranges in canonical form.** SpiralDB replays ranges "in supplied order and retains
  overlaps", so Orcapod sorts and merges them before asking; a key set from a `SemiJoin` is
  sorted. Rows still arrive in key order, so the result's row order is the order the
  unrestricted read would have had, filtered (C3).
- **Fallback (C10).** The residual is applied with `filter_mask`, the same kernel `Filter`
  uses, on both paths. A source that does not implement pushdown answers "nothing pushed"
  and is read whole, as today. Nothing is ever refused because a backend cannot push a term.

**Why it keeps the rules.** The batches are the source's own rows and values (C1); the
source still builds its stream through `SourceStreamBuilder` and `ArrowTableStream`, which
check types, large variants, token shapes and dictionaries (C2, C4); the key columns are
always read, so record ids, system tags and source-info tokens are those of the full read
(a token names source, record and column, so a column not read has no token to lose);
the output schema is the logical plan's, derived from the source's declared Arrow schema,
never from the scan (C5); sync and async share `plan_scan` and the residual kernel (C6);
hashes are computed after, over the same Arrow data (C7); `Filter` keeps its identity in
every downstream hash whether or not it was pushed down, and a source's identity was already
independent of restrictions (C9).

### 5.2 Layer 2, match kernels (build when a backend can do it better)

`Join`, `SemiJoin`, `MergeJoin`, `Rejoin` and `GroupBy` already split their work in two: an
engine decides *which rows* match or group, from prepared keys and row numbers
(`arrow_keys.polars_key_frame`, `join._matched_pairs`), and Orcapod takes every output value
from the input Arrow tables by row number (`take`, list offsets). Layer 2 names that split as
an interface:

```text
MatchKernel:
    inner_pairs(left_keys, right_keys) -> (left_rows, right_rows)
    semi_rows(left_keys, right_keys)   -> left_rows
    group_order(keys, order_keys)      -> (row order, group boundaries)
```

with keys prepared by `arrow_keys` (so the engine sees integers, floats, strings, binary,
lists and structs of those only) and C8 semantics stated as part of the contract. Polars stays
the default kernel. A backend kernel (DataFusion, or a SpiralDB key lookup for a semi-join
of a small key set against a keyed table, which is a layer-1 key-set scan) can replace it per
call. Because values never pass through the kernel, C1, C2 and C4 hold by construction; only
the pairs must be checked (section 5.5). Row order of the pairs must not leak: the operators
that today keep "Polars' join order" would have to put pairs in a canonical order (by left
row, then right row) before taking values, which is a behaviour change for Join's row order
(not for any hash: rows enter hashes in canonical identity order).

### 5.3 Layer 3, whole-plan delegation (not now)

Running filters, joins and grouping inside the backend and taking its rows would need, on
the backend's side, Orcapod's float matching rule, its type rules at every depth (extension
types, non-null nested flags, large variants), its provenance construction (system-tag
names with pipeline hashes, folded system tags, typed source-info tokens) and a canonical
row order. None of the candidates provides these, so each would be re-implemented and
verified per backend. If a backend ever earns it, Substrait is the plan format and
DataFusion (which spiral-sdk already embeds) the likely consumer; the verification method
of section 5.5 would apply unchanged. Function application is never delegated: a function
pod runs Orcapod's Python function by definition.

### 5.4 Who plans

Orcapod plans, from the logical graph; the backend only answers what it can do (5.1).

- **Plain streams.** A `Filter`, a column selection or drop, and a `SemiJoin` on the
  source's key columns directly over a source can be folded into the source's scan when the
  stream is read. The streams stay as built: hashes, `head()`, previews and schemas are those
  of the logical graph.
- **Jobs.** A job node stores what it computes, and nodes are the unit of caching and of
  staleness. Folding is allowed only into the read of a `SourceJobNode`, for operators whose
  node stores nothing (`CacheMode.OFF`), so no stored table loses a row it would have held.
  A caching operator node (`LOG`, `REPLAY`) is not folded (question Q1).
- **What is never folded:** anything that would make the read depend on a value computed
  downstream in the same run, beyond a `SemiJoin`'s right side (question Q2).

### 5.5 How results are verified to be bit-identical

1. **A conformance suite per source and kernel**, in CI: every pushdown capability and every
   kernel is run against the reference path (read everything, apply `filter_mask` /
   the Polars kernel) on the shared several-item fixtures
   (`tests/test_core/operators/several_items.py`) and on an adversarial value set: `date64`
   off midnight, `time64[ns]`, `decimal256`, `float16`, NaN payloads (quiet and signaling),
   `-0.0`, nulls at every depth, logical types, non-null nested fields, fixed-size lists. The
   comparison is `ArrowTableStream` equality on schema (fields, metadata, nullability) and
   on starfix `hash_table` of the result, plus row order where order is defined.
2. **An identity test (C9)**: every golden case is run with pushdown off and on; every pinned
   hash, stored path, record id and source id must be equal. A new engine path fails until it
   passes.
3. **A live SpiralDB suite** (as the existing live tests, throwaway tables in the test
   project): the same comparisons against a real keyed table with key-prefix and range reads.
4. **Exactness is declared, never inferred from a run.** A capability table per source (term
   kind times Arrow type) is the only thing that marks a term exact; the suite tests every
   entry of the table.

## 6. What it would take

| Phase | Content | Size |
|---|---|---|
| P0 | ITL-1768: `SpiralDBTableSource` passes `columns` and key ranges for its own restrictions (a key-prefix equality plus a range becomes a `KeyRange`). Independent of this design; its first user. | S (days) |
| P1 | `ScanRequest` / `plan_scan` / `scan` on the source protocol; residual through `filter_mask`; implementations for SpiralDB (translation exists in the connector), the in-memory sources (trivial: everything residual or a direct Arrow filter), Delta (`pyarrow.dataset` expressions for the exact subset), the database sources (SQL `WHERE` for the exact subset). Conformance suite (5.5, items 1 and 4) built with it. | M (1 to 2 weeks) |
| P2 | The planner for plain streams and `CacheMode.OFF` operator nodes over a source job node; the identity test (5.5, item 2); live suite (item 3). | M (1 to 2 weeks) |
| P3 | Optional: `MatchKernel` with Polars as the default and canonical pair order; a SpiralDB key-set kernel for `SemiJoin` against a keyed table. | M |
| P4 | Not planned: whole-plan delegation through Substrait or DataFusion SQL. | L |

## 7. What it would break or move

- **Hashes, stored paths, record ids, source ids: none.** The engine and the amount pushed
  down enter no identity (C9), and the identity test of 5.5 enforces it.
- **Stored tables: none.** Folding stops at caching nodes (5.4).
- **Behaviour:**
  - Fewer rows and bytes read; reads of a large keyed table under a key prefix and a range
    stop scanning the whole table.
  - Errors may be raised later or not at all for data never read: a type or nullability
    problem in a column or row the plan no longer reads (a null in a non-nullable column of a
    pruned column, a row outside the key range) is not reported. Today it is. (Question Q3.)
  - `max_rows` (the source's "too large" guard) would count the rows read after pushdown,
    not the table's.
  - P3 only: `Join`'s output row order becomes canonical (left row, then right row) instead
    of Polars' order. No hash moves (rows enter hashes in canonical identity order), but the
    order a user sees, and a stored operator cache's row order, could change; the developer
    decided column order is not a result, and row order of an unordered result is the same
    kind of thing, but this needs the developer's call (Q4).

## 8. Measurement

Not run. The standing rules forbid benchmarks without the developer's approval, and the
machine-wide heavy-process slots are allocated by the coordinator. The intended measurement,
if approved, on synthetic throwaway tables in the test project, as the agent workload:

1. A keyed table (a string key prefix, an integer second key, a wide binary column, a few
   scalar columns; about 10 million rows); a read restricted to one prefix and a range of the
   second key, projecting two scalar columns.
2. The same read: (a) Orcapod today (filter in the scan, no projection, no key range);
   (b) spiral-sdk directly with `columns` and `key_ranges`; (c) a Polars `LazyFrame` over a
   `register_io_source` that translates projection and predicate into the SDK scan;
   (d) the layer-1 design, approximated by (b) plus Orcapod's stream building.
3. A join of the restricted read with a small keyed table on the key, through (a) Orcapod's
   `Join`, (c) Polars' lazy join, and (e) a SpiralDB key-set read of the large table followed
   by Orcapod's `Join`.

The expectation from the code read: most of the gap between (a) and (b) is projection and
key ranges (P0, P1), not the operator engine; (c) can match (b) on the read but changes
values (section 4.2). A profiling report of Orcapod's read path was being prepared in
parallel and was not available when this spec was written; its findings should be checked
against P0 and P1 before sizing them finally.

## 9. Open questions for the developer

- **Q1.** Fold pushdown only up to the first caching node (recommended), or also through
  `LOG` / `REPLAY` operator nodes, storing only the rows the folded plan produces?
- **Q2.** A `SemiJoin` whose right side is small could become a key-set read of the left
  source: the right side would be computed before the left is read. Accept that ordering
  inside a run?
- **Q3.** Is it acceptable that a check on data never read (a null in a pruned non-nullable
  column, a row outside a key range) is no longer reported, or must a pushed-down read still
  validate what the full read would have?
- **Q4.** For P3, accept a canonical row order of `Join`'s output (a visible behaviour change,
  no hash change)?
- **Q5.** Keep Polars as the default match kernel, or move to an Arrow-native engine
  (DataFusion, Acero) for matching too? Polars is adequate today because it sees only
  prepared keys.
- **Q6.** Approve the measurement of section 8 (one heavy process, throwaway tables in the
  test project)?
- **Q7.** Is whole-plan delegation through SpiralDB's DataFusion SQL engine (layer 3) a goal
  at all, or should the design say "never" and keep Orcapod the only executor of operators?
