# Arbor probes (ITL-1904)

Live probes of SpiralDB arbor tables, the evidence behind the arbor connector design
(`docs/dev/specs/itl-1904-arbor-design-delta.md`). Not run in CI.

- `probes/`: the scripts. `p01` to `p08` are the 2026-12-03 probes; `p09` was added on
  2026-12-09; `p99_cleanup.py` drops, in one commit, every table the run's ledger names.
- `raw-<date>-sdk-<version>/`: one folder per run, the output of each script under its own name,
  plus `created_tables.jsonl` (the ledger).

Run one probe from `probes/` as a SpiralDB identity that may write to a throwaway project:

```
export SPIRAL_CLIENT_ID=... SPIRAL_PRIVATE_KEY=...      # never print the key
export ARBOR_PROBE_PROJECT=<throwaway project>  ARBOR_PROBE_RAW=<output folder>
uv run --extra spiraldb python -u p02_schema.py > "$ARBOR_PROBE_RAW/p02_schema.txt" 2>&1
```

Every table is named `arbor_study_<UTC time>_...`. Always finish with `p99_cleanup.py`; its
output must end with no `arbor_study_*` table remaining. `p03_conflicts.py` stops at case F (a
`large_string` merge source is refused, itself a finding); `p03b_conflicts.py` runs the rest.
`p04_merge_cost.py N` and `p05_keys_bloom.py [N]` take table sizes.

The scripts were made ruff- and basedpyright-clean after the 2026-12-09 runs (explicit imports,
one statement per line, typing), so line numbers in the raw tracebacks are those of the scripts as
run. Two fixes changed what a script prints: `p01_paths.py`'s last listing reads
`resource.descriptor.resource_id` (it raised `AttributeError` in both runs), and
`p09_recover_time_nulls.py` tells `time32[s]` from `time64[us]` by type instead of `unit`.
