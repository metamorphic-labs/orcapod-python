# SpiralDB arbor connector: implementation plan (ITL-1904)

Design: revision 2 (approved 2026-12-09) and its delta,
`docs/dev/specs/itl-1904-arbor-design-delta.md`. Outside 0.4.0: each stage is its own PR to
`main`, and the stored format stays provisional. Names: `SpiralDBArborConnector`, module
`databases/spiraldb_arbor`, saved `connector_type` `spiraldb_arbor`; the source kind stays
`spiraldb_table`.

Sizes: S up to about 500 changed lines with tests, M up to about 1500, L more.

## Stage 1: read an arbor table as a `SpiralDBTableSource` (read only), M to L

Developer decision ARBOR-STAGE1-READ (2026-12-09).

1. `databases/spiraldb_arbor/connector.py`: `SpiralDBArborConnector(project_id, *, prefix=None,
   overrides=None)`, read only (no `writable`, no `write_lock` yet). Sign-in through
   `spiraldb_keyed.sign_in.require_sign_in` and the shared SDK client (ITL-1457), never a
   device login. `lookup_table(name)` resolves `name` at the head of `main` and returns a
   handle.
2. `databases/spiraldb_arbor/table.py`: the handle of one exact arbor version, offering the read
   interface `SpiralDBTableSource` uses on a keyed table: `table_id` (the arbor resource id),
   `version` (the version id), `arrow_schema()` (the presented schema, after the codec),
   `scan_batches(columns, filter, limit, batch_rows)`, `count_rows`, `row_count_estimate`. A
   small protocol in `protocols/` names this interface, so the source takes either handle
   without importing a concrete backend into the other.
3. `databases/spiraldb_arbor/codec.py`, read half: plain variants become large (the stream does
   it anyway; the codec states it so the schema compared at a check is the presented one);
   `map` cannot occur (arbor refuses it); with a catalog row (stage 1b), logical types and
   `fixed_size_binary(n)` are restored from `logical_schema` and `encodings`, refusing a stored
   schema that does not match. Refusals in one table, as the keyed codec's `REFUSALS`.
4. `SpiralDBTableSource` gains the arbor form (argument shape below). Everything else is the
   source's usual behaviour: tag columns, data-tags (`tag_only_columns`), `record_id_columns`
   as key columns forming the record ids, the key-type and null-key refusals, `where` pushed
   down as SpiralDB expressions with the same exactness rules, `max_rows`, `batch_rows`,
   `head()` and the preview reading a bounded first slice, `check_for_new_data` comparing the
   head's version and resource id with the pinned ones (a table dropped and created again is a
   replaced table, refused as for keyed), `to_config` / `from_config`, `tags_as_data`.
5. Serialization: the saved source config names the backend (below); loading a job restores it.
6. Tests, failing first: unit tests with a fake arbor client for every rule above (several key
   columns in two orders, two or more tag and data columns, sync and async paths, restrictions
   of several terms); a live test module marked like the keyed live tests (skipped without the
   workload credentials, never in CI's default run) that creates throwaway tables in the
   throwaway project and drops them in a finalizer.
7. The probes become the live suite of revision 2 §8 (`docs/dev/scripts/itl-1904/probes`, run
   by hand on every spiral-sdk bump), with a pass/fail line per claim.

Stage 1b (S to M, may fold into stage 1): reading Orcapod's own catalog
(`<prefix>.__orcapod_catalog__`) to restore logical types and `fixed_size_binary`. Nothing
writes a catalog before stage 2, so its tests write catalog rows by hand through the SDK.

## Stage 2: writable database, L

`SpiralDBArborConnector(..., writable=True, write_lock=NoWriteLock())` as an
`ArrowDatabaseProtocol` store through `connector_arrow_database.py`: table names
(`<prefix>.<hint>-<16 hex>`, with a digest-length parameter for `store_table_names`), the
catalog table and its creation commit, per-table commits (result then pipeline), write-if-missing
by key read plus append with run-local key sets, conflict replay from the batch in memory (3
attempts), `recover()` on an unknown outcome, the codec's write half (plain variants,
storage types, `fixed_size_binary` as `binary` with its width), `list_table_paths` from the
catalog, stale-layout discovery, the `WriteLock` seam at the three points. Saved
`connector_type` `spiraldb_arbor`. Possibly split: 2a stores (function, operator, cached
source), 2b side-effect log and the claim.

## Stage 3: migration from the keyed backend, M

`spiraldb_arbor/migrate.py` (list, copy, verify, migrate) and the CLI command of revision 2 §7;
re-runnable, one commit per table, verification table.

## Stage 4: the default-choosing entry, S

The aliased SpiralDB database of ARBOR-SCOPE, keyed by default; switching its default to arbor
is a later developer decision.

## Decisions stage 1 needs (proposals; identity questions go to the developer)

**Decided 2026-12-09:** every proposal below was approved as written (Q1, Q6 and Q7 by the
coordinator; Q2 to Q5 and Q8 by the developer). Stage 1 reads plain arbor tables; catalog
reading is stage 1b.

1. **Argument shape.** Proposal: `SpiralDBTableSource(project_id, table_name, backend="arbor")`,
   default `"keyed"`; with `"arbor"`, `dataset` is refused (arbor has none). Alternative: a
   connector object argument. The kind stays `spiraldb_table` either way.
2. **Default source name** (enters the source id and so every downstream hash). Proposal:
   `spiraldb_table_v1:<project_id>/<table_name>@<resource id>`. `/` cannot occur in an arbor name
   or a project id, so it never reads as the keyed form `<project>.<dataset>.<table>@<table id>`
   (an arbor name may hold `.`). The resource id plays the keyed table id's part: a table
   dropped and created again is a new source. `SOURCE_VERSION` stays 1 (no keyed read changes).
3. **Record ids.** An arbor table has no primary key, so `record_id_columns` is required with
   `backend="arbor"` (refused when absent, as `()` is). Key values follow the usual source rule
   (strings, integers, booleans, timestamps and dates as ISO text; null and repeated keys
   refused when read).
4. **Versions.** `asof` is a keyed microsecond version; arbor versions are ids. Proposal: `asof`
   refused with `backend="arbor"` in stage 1; the source pins the head's version when built
   (as keyed does); reading an older arbor version (`commit=` or `version=`) is later work.
5. **`limit`.** Keyed reads "the first rows in key order"; an arbor scan returns the stored order,
   which compaction may change, so the rows a limit returns would depend on the store's
   history. Proposal: refuse `limit` with `backend="arbor"` for now. `head()` and the preview
   still read a bounded first slice (display only, no identity).
6. **Saved config.** Proposal: the source config gains `backend: "arbor"` (absent means keyed),
   plus `prefix` when given.
7. **Prefix.** A reader of a plain arbor table needs no prefix; it is only the catalog's scope
   (stage 1b, stage 2). Proposal: optional in stage 1, used only to find the catalog.
