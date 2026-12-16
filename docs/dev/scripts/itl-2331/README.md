# ITL-2331: live check of the read of a keyed table's first rows

`acceptance_first_rows.py` ran once against the live service (spiral-sdk 0.16.80, this
branch), on a throwaway synthetic keyed table in a test project, dropped at the end
(the drop was checked: opening the table by id fails). The table: key
`(version string, probe int64, unit int64)`, 1,200 rows, one column of 1 MiB of
random bytes per row, written in 12 overlapping writes, write `w` holding the units
equal to `w` modulo 12 (every few consecutive keys lie in different writes). Output
is redacted: no project, dataset, table name or id. The raw standard output is
`run1-output.txt` (an earlier attempt failed in the script's own instrumentation
before any Orcapod read and is not kept).

## Findings

1. **The read before ITL-2331 is refused.** One SDK scan of every column with
   `limit=20` and `batch_rows=8192`, as Orcapod sent it, is refused for the request
   memory budget (`Scandal:BudgetExceeded`) during the read, after 31 s.
2. On this table a scan of the key columns alone still reads (1,200 rows, 0.6 s); the
   larger tables of the report refuse it too, which the fake SDK models
   (`limited_row_budget`).
3. **`SpiralDBTableSource(limit=20, max_rows=None).as_table()` reads.** Requests of
   20 (refused), 9, 4, 4 and 1 rows return the first 20 keys, in key order, each once,
   with the latest value of each key; no key scan; the table is not marked as key
   planned; one info log line for the read. About 64 s, most of it the refused first
   request.
4. **A table already marked as key planned** reads its first rows the same way, with no
   key scan.
5. **`head(20)`** reads the same rows; its note is `first 20 rows of about 1,200` (the
   count of the keys reads on this table).
6. **The migration script's first-rows read** (`first_rows_digest`) completes, and its
   digest equals the hash of the rows of 3.

Usage is in the script's docstring.
