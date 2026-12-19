# ITL-2325 live check: recording a table's schema again

Run on 2026-12-15 with `itl_2325_live_record_table_schema.py`, against a test project
(named on the command line, `<project>` below), signed in as a workload through the
`SPIRAL_*` environment variables (no credential is in the script or here). The script
makes a new dataset per run and drops both of its tables at the end.

```
$ uv run --extra spiraldb python docs/dev/scripts/itl_2325_live_record_table_schema.py <project>
dataset: itl_2325_4c86bebed6bb
created; schema: k: large_string not null
v: int64 not null
SDK reports: k: string
note: string
v: int64
open refused: table <project>/itl_2325_4c86bebed6bb/units: table schema: the columns of version 1797366213034015 are not those of the table's row in __orcapod_schemas__: in the table but not recorded: ['note']
recorded added columns: ['note']
second call: no-op
reads with: k: large_string not null
note: large_string
v: int64 not null
rows: [{'k': 'a', 'v': 1, 'note': 'x'}, {'k': 'b', 'v': 2, 'note': None}]
LIVE CHECK PASSED
dropped: units
dropped: __orcapod_schemas__
```

What it shows: a table made by `SpiralDBTableSource.create` keeps its recorded
nullability (`k` and `v` non-null); a column added with spiral-sdk directly makes the
open refuse; `record_table_schema` records exactly the added column (nullable, as SpiralDB
reports it) and keeps the recorded flags; a second call writes nothing; a fresh connector
and a new source read the table with its rows. Both tables were dropped afterwards.
