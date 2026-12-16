# ITL-2331: live check of the read of a keyed table's first rows

`acceptance_first_rows.py` ran against the live service (spiral-sdk 0.16.80, this
branch at commit f103e996b), on a throwaway synthetic keyed table in a test project,
dropped at the end (the drop was checked: SpiralDB answers "resource not found" for
the table id). The table: key
`(version string, probe int64, unit int64)`, 1,200 rows, one column of 1 MiB of
random bytes per row, written in 12 overlapping writes, write `w` holding the units
equal to `w` modulo 12 (every few consecutive keys lie in different writes). Output
is redacted: no project, dataset, table name or id. The raw standard output is
`run1-output.txt`. Two earlier runs at the branch's first commit gave the same
results (one first failed in the script's own instrumentation, before any Orcapod
read) and are not kept.

## Findings

1. **The read before ITL-2331 is refused.** One SDK scan of every column with
   `limit=20` and `batch_rows=8192`, as Orcapod sent it, is refused for the request
   memory budget (`Scandal:BudgetExceeded`) during the read, after 32 s.
2. On this table a scan of the key columns alone still reads (1,200 rows, 0.6 s); the
   larger tables of the report refuse it too, which the fake SDK models
   (`limited_row_budget`).
3. **`SpiralDBTableSource(limit=20, max_rows=None).as_table()` reads.** Requests of
   20 (refused), 9, 4, 4 and 1 rows return the first 20 keys, in key order, each once,
   with the latest value of each key; no key scan; the table is not marked as key
   planned; one info log line for the read. About 62 s, about half of it the refused
   first request. The run shows a budget retry (1 refused for the budget, 3 read on
   retrying). The key-planned fallback after a refused request of one row is not
   shown live: on this table a request of one row reads. The fake SDK tests cover it.
4. **A table already marked as key planned** reads its first rows the same way, with no
   key scan.
5. **`head(20)`** reads the same rows; its note is `first 20 rows of about 1,200` (the
   count of the keys reads on this table).
6. **The migration script's first-rows read** (`first_rows_digest`) completes, and its
   digest equals the hash of the first 20 rows read by one SDK request per key.

On a table where SpiralDB refuses even a request of one row and the scan of its key
columns, no limit reads it: the read raises `SpiralDBScanTooLargeError`. Making such a
table readable needs a change on SpiralDB's side.

Usage is in the script's docstring.
