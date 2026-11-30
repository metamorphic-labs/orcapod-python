# ITL-1793: evidence scripts

- `diff_dump.py OUT.pkl WORKDIR`: dumps every datagram that `iter_data` and
  `async_iter_data` yield for 106 streams (every source kind, operator outputs, function
  pod streams, job nodes after a sync, a load-only and an async run, and `as_source()`):
  `as_dict`, `as_table` (schema with metadata, values), `arrow_schema`, `schema`, `keys`,
  the content hash, the data context, meta, and system tags or source info. Run it once
  with the base revision's `src` first on `PYTHONPATH` and once on the branch.
- `compare.py MAIN1.pkl MAIN2.pkl BRANCH.pkl`: compares the dumps (see its docstring).
- `bench.py [ROWS]`: times `iter_data`, and `iter_data` plus `as_dict` on every row, for an
  in-memory keyed source.
- `live.py OUT.pkl TABLE[,TABLE]`: read-only, against `LIVE_PROJECT`: one digest per row
  over every view of its datagrams, and the same timings, for SpiralDB tables.
