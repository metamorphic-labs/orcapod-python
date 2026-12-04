# Quick test profile

Run the quick behavior inventory from the root:

```sh
uv run pytest --test-profile=quick -m 'not postgres' tests/
```

Plain pytest is the full profile. To run an individual case with the full
fixture sizes, use its file or node ID without `--test-profile=quick`.
PR CI also runs the locked goldens and hash labels, the full specification and
PostgreSQL suites, and both fresh dependency-range hashing jobs. The golden
contract can be run on its own in a locked environment:

```sh
uv sync --locked --all-extras --dev
uv run pytest --locked-hash-contract tests/test_hashing/golden \
  tests/test_hashing/test_hash_label_rule.py tests/test_hashing/test_labelled_hash.py \
  tests/test_hashing/test_type_annotation_golden.py tests/test_check_golden_tags.py
```

The file/function inventory is in `tests/quick_inventory.py`. Alignment pairs
scenario, input order, orchestrator entry point, completion order, store, and
read view. Keep the reversed duplicate-key sentinel on both stores. Schema
prediction pairs step, column pairs, configuration, tag mode, orchestrator and
row state, with explicit all-info sentinels for joins and aggregation.
The row and batch channel matrices keep a named set that executes every
operator kind, including tied, nullable and exact-value sentinels. Array
normalization pairs source type, operator and row state. The order-invariance
registry retains actual executions of the source and operator kinds.
Keep every executable documentation page. The standalone site generator
tests stay full-profile alongside the separate CI site build. Serialized
job readback keeps mixed restored sources, explicit rebinding, equal-hash
rebinding and compile/load-only cases in quick mode.
Connector coverage uses a local S3 smoke, a fake keyed service, and real
in-memory, local Delta and SQLite stores. Live PostgreSQL and keyed service
tests require their respective CI environments.

Collect quick node IDs with `--collect-only -q -o addopts=` and compare the
output lines containing `::` across two values of `PYTHONHASHSEED`. An xdist
quick run also checks that workers collect the same IDs. For rollout, use
Actions job start and completion timestamps and the JUnit, per-phase timings and branch coverage
artifacts. Compare paired runs with the same commit, interpreter, runner,
worker count, extras and cache state. Compare the quick union with the full
baseline, including the separate contract and service jobs in their matching
environments.

## Mutation experiment

The experiment lives here because it measures a developer test workflow and
has no runtime dependency or CI role. It uses the Python standard library.

```sh
uv sync --locked --all-extras --dev
uv run python docs/dev/scripts/quick_profile/mutation.py \
  --revision HEAD --seed 1985 --sample-size 385 --audit 30 -n 8 \
  --report /tmp/orcapod-mutation.json
```

Allow a long-running machine slot. The tool runs one pytest invocation at a
time. It times both clean suites first and aborts if either fails. Every
candidate in a seeded sample injects one source edit into a temporary clone at
the requested commit. The original checkout is untouched. Resuming with the
same command reads the JSON checkpoint and checks the revision, seed,
interpreter, options and sampled edits. Keep that report outside the repository.

The experiment compares the local quick behavior profile against full
`tests/` with PostgreSQL and live cloud services disabled. The local S3 test
uses its synthetic server. The same seed for Python and Hypothesis is supplied
to both suites. The CI specification, PostgreSQL and live service jobs are
outside the experiment. The tool treats assertion or collection failures as
kills and times each mutant run out at three times the corresponding clean
baseline by default. A timeout counts as a kill. Invalid edits and edits with
identical recursive bytecode and operands are excluded before sampling is
complete. This catches mutations erased by the compiler in unreachable code.
Semantically equivalent or unreachable edits that change bytecode can remain.

The full profile includes the quick node IDs and keeps the exhaustive variants.
It reruns every quick survivor plus a seeded random audit of 30 quick kills.
Other quick kills are credited to full if that audit passes. A surviving audit
mutant causes direct full runs for every other mutant. The audit matters
because test order, larger fixtures and generated property examples can change
the result even when one profile collects a subset of the other's node IDs.

The checkpoint reports the quick and full counts on the same sample, 95%
Wilson intervals, clean and elapsed times, and the path, line and fault type of
every quick miss detected by full. At 385 mutants the worst-case Wilson
half-width is just under five percentage points. The intervals describe
sampling variability over the implemented fault model.
