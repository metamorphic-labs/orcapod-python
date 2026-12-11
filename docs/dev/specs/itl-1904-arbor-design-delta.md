# SpiralDB arbor connector: design delta after the 2026-12-09 probe rerun (ITL-1904)

Status: step 0 of ITL-1904. Design revision 2 of the arbor connector (`SpiralDBArborConnector`,
module `databases/spiraldb_arbor`, saved `connector_type` `spiraldb_arbor`) was approved by the
developer on 2026-12-09. This note records what changed in SpiralDB and spiral-sdk between the
first measurement (2026-12-03) and the rerun (2026-12-09), and what that changes in revision 2.
Outside 0.4.0: the stored format stays provisional.

Evidence: `docs/dev/scripts/itl-1904/` holds the probe scripts (`probes/`), the raw output of the
rerun on the pinned SDK (`raw-2026-12-09-sdk-0.16.80/`) and of a preview run on the newest
release (`raw-2026-12-09-sdk-0.16.85/`). Every write went to throwaway tables named
`arbor_study_<UTC time>_...` in a throwaway project, as the same agent workload as on
2026-12-03; each run's `p99_cleanup.txt` lists the tables it dropped and shows that none is left.

## 1. SDK versions

| | 2026-12-03 | 2026-12-09 |
|---|---|---|
| Pinned (`pyproject.toml`, `uv.lock`) | 0.16.80 | 0.16.80 (unchanged) |
| Newest on PyPI | 0.16.80 | 0.16.85 |

The Python sources of 0.16.80 and 0.16.85 differ only in the generated service wire modules and
one docstring:

- `tables.py`, `projects.py`, `keyed_tables.py`, `expressions.py`: identical. The table, commit,
  frozen-commit, scan and merge interfaces the design uses are unchanged.
- The catalog wire objects gain commit attribution (`CatalogAttribution`: client id and the
  principal kind: user, workload, service, application, installation) on commit records.
  Informational; the design does not read commit records.
- `VectorIndex.search_batch`'s docstring (not used).
- The native libraries differ (`libspiral`), so behaviour is checked by the preview run, not
  assumed from the Python diff.

## 2. Behaviour on the pinned SDK: unchanged

Every probe of 2026-12-03 (p01 to p08) gave the same outcome on 2026-12-09, after normalizing
times, stamps and ids (`diff` of the two raw outputs). In particular:

- **Path grammar** (R§1): one root segment of 1 to 255 UTF-8 bytes; `/`, `@`, control characters,
  `.` and `..` refused at staging; nested paths still "not yet". No datasets.
- **Schema** (R§2): schema metadata, field metadata and `ARROW:extension:*` still dropped;
  `spiral:field_id` added; top-level and nested non-null flags kept; large variants stored as
  plain; `dictionary` and `string_view` stored decoded. `Table.schema()`'s docstring now says it
  includes "Arrow extension metadata"; measured, it still does not (p02, p07). The live suite
  keeps checking it: if it starts keeping metadata, the catalog's `logical_schema` stays the
  source of truth and the stored metadata is only cross-checked.
- **Types** (R§2): `fixed_size_binary` and `map` refused; everything else round-trips.
- **Conflicts** (R§3, R§4): a taken name fails at publish (namespace conflict); two appends to
  one table from one head conflict (case C), so do two `merge_rows` with disjoint keys (case F)
  and two processes writing one table (p07); different tables never conflict. The gating
  check of revision 2 §4.3 (a) still holds.
- **merge_rows keys** (R§5): the source must carry the stored types exactly (no large variants)
  and every column; null keys never match; duplicate source keys refused; struct and list keys
  refused.
- **Drop and retention** (R§6): drop unbinds and retires; old versions readable by commit
  snapshot or id; re-creation is a new resource; still no retention or garbage collection.

## 3. New measurements (probe 9)

- **Frozen commits** (closes OPEN 4 of revision 2, short of forcing a lost response):
  `recover()` returns `None` before publication and the new head after it; publishing the same
  frozen commit again returns the same head; `save()` (about 1 KB of JSON) then
  `Project.resume_commit()` gives a commit whose `recover()` and `publish()` return that head
  again; the rows were written once. A frozen commit that lost a conflict raises
  `PublishConflict` and its `recover()` returns `None`. Revision 2 §4.6 stands as written.
- **Null into a non-null field through `merge_rows`** (closes OPEN 9): refused, for a key column
  and for a non-key column (`Column 'v' is declared as non-nullable but contains null values`),
  as `append` and `write_table` refuse it.
- **Timestamps.** Every unit (`s`, `ms`, `us`, `ns`), UTC, a named zone (`Asia/Tokyo`), a fixed
  offset (`+09:00`) and no zone are stored and read back with their exact type, zone included,
  and equal values; so are `date32`, `date64`, `time32[s]` and `time64[us]`. A `merge_rows` key
  may be a timestamp or a date; the source's zone must equal the stored zone exactly (a UTC key
  against a stored `Asia/Tokyo` column is refused).
- **Key types and ITL-2128.** The refusal of timestamp and date keys that ITL-2128 is about
  belongs to keyed-table creation. Arbor tables have no primary key, and arbor `merge_rows`
  still accepts timestamp and date keys (p05, p09). It does not affect arbor: Orcapod's own
  arbor tables key on `__record_id` (non-null `binary`), and a source reading an arbor table
  forms its record ids itself from the key columns it is given (stage 1 below).

### Scan filters (probe 10, `raw-2026-12-09b-sdk-0.16.80/`)

What the read path pushes down to an arbor scan, measured on one table:

- **Literal types must equal the stored type exactly** (nullability aside): an `int32` literal
  against an `int64` column, a `float64` literal against a `float32` column, an `int64` literal
  against a `float64` column, a naive or nanosecond timestamp against `timestamp[us, tz=UTC]`
  are all refused (`Comparison requires equal dtypes`). `large_string` literals do not exist in
  the SDK (`unsupported literal Arrow type`), nor does a null literal of a non-nullable type.
  So the keyed path's literal rule (plain variants, a timestamp as a count of the stored unit,
  `_literal`) applies unchanged, against the stored (plain) schema.
- **Floats compare in a total order**: `f == 0.0` and `f == -0.0` match different rows, `f ==
  NaN` matches the NaN, `f > 1.0` includes the NaN, and `f >= -0.0` includes `0.0`. These are the
  rules the keyed path already assumes for SpiralDB (`0.0` not equal to `-0.0`, NaN equal to NaN),
  and the reason the source refuses equality to `-0.0` or NaN and float ranges for now
  (ITL-1477, ITL-1480).
- Strings (non-ASCII included), integers, booleans, timestamps (as a count or a datetime of the
  stored type) and dates filter as expected, with `and_`, `or_`, `lt`, `lte`, `gt`, `gte`.
- A filter on a column outside the projection works; `limit` counts rows after the filter.
- **Order**: a scan returns the stored order, which is append order (rows appended `7, 6`
  came back `..., 7, 6`), in batches of `batch_rows`. Revision 2 §6 already treats a table as
  a set of rows; this is why a limit on an arbor read is not proposed (plan, decision 5).

### Timings (absolute seconds, one client, 100k-row table, single samples)

| Operation | 2026-12-03 | 2026-12-09 |
|---|---|---|
| `write_table` of 100k rows (15 MB) | 3.70 | 4.54 |
| `merge_rows` 1k rows, all new | 9.36 / 7.04 | 4.99 / 4.08 |
| `merge_rows` 1k rows, all present | 2.54 / 5.95 | 2.30 / 2.41 |
| `merge_rows` 10k rows, half new | 4.39 / 3.13 | 3.28 / 2.79 |
| `merge_rows` 100k rows, all new | 7.97 | 5.76 |
| scan for one key (no bloom filter) | 6.03 | 1.55 |
| full scan of the `rid` column | 1.89 | 2.11 |
| `append` of 1k rows | 1.27 | 1.43 |
| publish | 0.16 to 0.19 | 0.12 to 0.32 |

`merge_rows` is now 2.3 to 5.8 s against about 3.6 s for key read plus append. Revision 2's
primitive choice (key read plus append, safe through per-table conflicts) still holds on cost,
but the margin is smaller than on 2026-12-03; OPEN 2 (cost at 10M and 100M rows) decides it for
large tables. 1M-row measurements were not repeated.

## 4. Preview: spiral-sdk 0.16.85

Probes 1, 2, 3b, 5, 6, 7 and 9 were run on 0.16.85 as well (`raw-2026-12-09-sdk-0.16.85/`):
every outcome equals the 0.16.80 run's, after the same normalization (only the winner of the
two-process race differs, as it may). Bumping the pin to 0.16.85 would change nothing the design
relies on; this work does not change the pin. 76 tables were created and dropped by that run.

## 5. What this changes in revision 2

Nothing in the decisions ARBOR-Q1 to ARBOR-Q10, ARBOR-Q5 / ASYNC-COMMIT or KEYED-LEASE-REMOVE.

- OPEN 4 (`recover()` and republishing) and OPEN 9 (null into non-null through `merge_rows`):
  closed by probe 9.
- OPEN 1 (the append-conflict contract): still open as a SpiralDB statement; the measured
  behaviour is unchanged, and the live suite keeps gating it.
- OPEN 2 (cost at scale): still open; the smaller `merge_rows` cost makes it more relevant.
- Revision 2 §6 codec: unchanged. Timestamp zones and units need no encoding.
- The `WriteLock` seam (PR #701) is on `main` as `databases/write_lock.py`,
  `acquire(project_id, dataset)`; arbor passes its prefix as `dataset` (revision 2 §5).
- New for the read path (stage 1): an arbor table has no primary key, its versions are ids
  (UUIDv7 text) rather than microsecond timestamps, and its scan order is the stored order, not
  a key order. Stage 1 therefore needs decisions the keyed source never needed; they are listed
  in the plan (`docs/dev/plans/itl-1904-arbor.md`, "Decisions stage 1 needs").
