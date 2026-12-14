# ITL-2026: measurements of SpiralDB's per-request budget on wide keyed tables

These probes ran against the live service with spiral-sdk 0.16.80, using throwaway
synthetic keyed tables in a test project. Each table was dropped after its run. Each
table has a two-column int64 key `(a, b)`, a small int64 column `gen`, and one wide
column `v` of incompressible random bytes. By default write `w` holds the keys with
`b % WRITES == w`, so every write spans the whole key range: the writes overlap. With
`PROBE_LAYOUT=disjoint`, each write holds one contiguous run of `a` values instead.
Output is redacted: no project, table name, table id or storage path appears. Only standard
output is redacted; standard error names each table created and dropped, for manual
cleanup, and is not committed.

| Run | Script | Table |
|---|---|---|
| 1 | `probe_bounded_reads.py` | 70 x 40 = 2,800 rows of 256 KiB (700 MiB) in 3 overlapping writes plus one upsert |
| 2 | `probe_bounded_reads.py` | 30 x 40 = 1,200 rows of 1 MiB (1.2 GiB) in 12 overlapping writes plus one upsert |
| 3 | `probe_budget_variants.py` | as run 2, without the upsert |
| 4 | `probe_span_sizes.py` | as run 3 |
| 5 | `probe_bounded_reads.py` (`PROBE_WRITES=1`, `PROBE_UPSERT=0`) | 1,200 rows of 1 MiB in one write (refused by the SDK at write time) |
| 6 | `probe_bounded_reads.py` (`PROBE_WRITES=3`, `PROBE_LAYOUT=disjoint`, `PROBE_UPSERT=0`) | 1,200 rows of 1 MiB in 3 writes of disjoint key ranges (10 values of `a` each) |

The raw output of each run is in `run<N>-output.txt`.

## Findings

1. **Today's read can be refused.** On run 2's table, one `KeyedTable.scan(None,
   batch_rows=8192).to_reader()` fails after 11 rows, at 27–34 s, with
   `Scandal:BudgetExceeded (the Keyed scan work needs more than the request's memory
   budget of 512 MiB)`. A key-only read of the same table passes: 1,200 rows in 1.6 s.
   Run 1's table (3 writes of about 233 MiB each) is read whole in 34 s with no
   refusal.
2. **`read_ahead_bytes` and `batch_rows` do not avoid it.** With `read_ahead_bytes`
   of 64 MiB or 8 MiB, the full read is refused at the same row (run 3). With
   `batch_rows=1` and 8 MiB of read-ahead, the read got 211 rows in 627 s and then
   failed because the storage signing credential expired. On run 1's table, 32 MiB of
   read-ahead and `batch_rows=16` made the full read 18 times slower: 623 s against
   34 s.
3. **Keyed scans have no splits.** `Scan.splits()` returns `[]` on every keyed table,
   and `read_work` raises "this scan has no splits to read" (runs 1 and 2). So
   `stripe_splits`, `read_work` and `count_rows(items)` cannot plan or read pieces of a
   keyed table, and no per-split byte estimate exists. The same empty list makes the
   current `max_scan_bytes` guard sum to 0, so the guard never fires on a real keyed
   table (filed as ITL-2311).
4. **The budget follows the overlapping writes a request touches, not the rows it
   returns.** In run 3, a key range of one leading key value (40 rows, 40 MiB, all 12
   writes) is refused. So is the same range under a filter that every row passes. A
   projection of the keys and `v` is refused too, while the keys and `gen` pass. One
   whole key per request passes, at 3.9 s per request. Run 4 reads ranges of `k`
   consecutive keys, which touch `k` writes and return `k` rows. With `k` from 1 to 3,
   no range is refused (5.0–8.5 s per request). With `k` of 4 or more, 2 of every 3
   ranges are refused, although they return only 4–12 MiB.
5. **A filter passes when its rows lie in few writes.** The filter `b == 7` passes in
   every run (5.6–6.7 s), because all its rows come from one write. A filter whose
   matching rows are spread across many writes needs the work of all of them.
6. **Splitting by key range does not reduce work that comes from overlapping writes.**
   In run 1 (no refusal), 10 key-range pieces took 84 s against 34 s for the single
   scan. In run 2, every piece of 3 leading key values was refused.
7. **Order across pieces.** No splits exist, so the order of rows across splits cannot
   be measured. Key-range pieces read in key order return every key once, with the
   upserted values (run 1: 2,800 rows, as the key-only count).
8. **Without overlap, the same data reads whole in one request.** Run 6 stores run 2's
   1.2 GiB in 3 writes of disjoint key ranges. Today's single scan reads all 1,200
   rows in 15.6 s with no refusal. On run 2's overlapping table, the same read is
   refused after 11 rows. Ten key-range pieces take 45.2 s, and the filter `b == 7`
   takes 14.4 s. One write cannot hold the whole table: the SDK refuses a keyed append
   above its 512 MiB Arrow staging budget (`Keyed write exceeded the 536870912-byte
   Arrow staging budget`, run 5). So a writer must split such a table into writes of
   at most 512 MiB, and keep their key ranges disjoint.

## Acceptance of the key-planned read (Phase 2)

`acceptance_key_planned.py` builds a table shaped like the case the fallback is for:
key `(version string, probe int64, unit int64)` with two hash-like `version` values,
ten probes under each (each probe under one version only), 60 units, and 1 MiB of
random bytes per row (1,200 rows, 1.2 GiB), in 12 overlapping writes. It reads the table
with the SDK and through `SpiralDBTableSource`, all at one version.

| Run | Layout | Output |
|---|---|---|
| A1 | `PROBE_LAYOUT=probe`: write `w` holds the probes `p % 12 == w` | `acceptance-probe-layout-output.txt` |
| A2 | `PROBE_LAYOUT=unit`: write `w` holds the units `u % 12 == w` (worst case) | `acceptance-unit-layout-output.txt` (stopped in step 3) |

9. **The key-planned read reads what one scan cannot (A1).** One scan of every column
   is refused after 31.0 s; the key-only scan takes 1.4 s. The first
   `SpiralDBTableSource.as_table()` is refused after 660 rows, then goes on in pieces:
   a piece of 540 keys and one of 270 are refused, pieces of 135 keys read. It returns
   all 1,200 rows, each once, in key order, with the values of the right write, in
   81.7 s. A second source object over the marked table reads them in 60.0 s (10
   pieces, no refusal). The largest batch handed to Orcapod is 62.9 MB.
   `where(probe=13)` reads its 60 rows in 5.4 s with one scan (a filter on a key
   column whose rows lie in one write passes, as in finding 5) and in 6.0 s as one
   key-planned piece on the marked table.
10. **Each request has a cost of its own (A2).** When every few consecutive keys lie in
    different writes, SpiralDB refuses any request that touches four or more of them
    (finding 4): pieces shrink to two or three keys, at about 4 s each, so a full read
    of 1,200 rows would take about 50 minutes. The read is correct but slow; the
    remedy is on the write side (finding 8) or a key order whose leading columns group
    each write's rows.
