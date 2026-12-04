# A quick test profile for development

**ITL-1971 acceptance target.** Every test job on a commit to a pull request
should finish in under **10 minutes of wall time**, including setup and
dependency installation. Keep full coverage jobs on merges to `main` and on
releases. Aim for roughly **10× less time in the main pytest step** than today's
25–27 minutes. The PR's overall critical path will have a different speedup
because license review, dependency resolution and other jobs still take time.

## Baseline

Collected from `342138ff4` with Python 3.12.16, pytest 8.3.5 and the local
development environment with PyTorch installed. Counts are pytest items,
including cases that would subsequently skip or xfail. Each Hypothesis
invocation counts as one item. Collection ran serially without executing tests
or starting a database.

| Suite | Selected cases | Relationship to other jobs |
| --- | ---: | --- |
| Main `tests/ -m 'not postgres'` | 52,820 | 612 files, 11,704 test functions or methods |
| Specification `test-specification/` | 567 | Separate contract and property suite. The hashing unit file has 49 and the source and stream unit files have 48 each. |
| PostgreSQL `-m postgres --postgres` | 283 | Main excluded these items from its 53,103 collected items. Connector integration has 103 and the hash cacher has 92. |
| Hashing `tests/test_hashing -m 'not postgres'` | 5,547 | Subset of main, measured with the local development environment. The schema storage-form file has 236 and the pandas value identity file has 186. |

The three disjoint collections total **53,670**. Hashing runs again in two CI
jobs with fresh dependencies, so aggregate CI executions across jobs and
interpreters can exceed 100,000 without the repository having that many
different pytest items. For comparison, both dependency-range jobs on the
earlier PR #609 collected 5,637, selected 5,545, and skipped 68. That is a
historical count in those environments. The current fresh-resolution job
metadata contains wall times and the local collect-only count supplies the
current file and function breakdown. [Historical hashing run](https://github.com/metamorphic-labs/orcapod-python/pull/609/checks)

On the Dec 4 main push for the same revision, the Python 3.13 main job spent
**1,535 s** in the pytest step and **1,569 s** in the job. The Python 3.12 and
3.11 main steps took **2,072 s** and **3,178 s**. A nearby PR had
**52,888** scheduled items across four xdist workers and reported 52,460
passed, 139 skipped, 271 xfailed and 18 failed in **1,627.44 s**. The PR log
first scheduled work about **70.5 s** after the pytest step began. Cold local
main collection took **141.62 s**, including imports and parameter generation.
A post-collection filter alone would leave that fixed cost in the quick loop.
[Main push checks](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088511)
[Nearby PR duration log](https://github.com/metamorphic-labs/orcapod-python/pull/705/checks)

### Where the cases and time go

There are **8,468** single-item test functions and **66** families with at
least 100 items. Those 66 families account for **21,414** items, including
goldens. A 10× reduction in item count cannot keep even one item from every
function. Use test purpose and measured cost to choose representatives.

| Main collection family | Items | What expands |
| --- | ---: | --- |
| `test_core/alignment/test_nodes.py` | 5,445 | Scenario, row input and completion order, run entry point, store and read view. Node-view alignment alone is 1,764, sync/async row parity 1,638, and readback alignment 1,134. |
| `test_pipeline/test_zero_row_column_order.py` | 2,888 | Step, column pairs, column configuration, orchestrator and run/load route. The two main output-schema prediction methods collect 336 each. |
| `test_hashing/golden/test_golden_hashes.py` | 2,644 | 2,571 direct golden entries plus contract checks. The whole golden directory collects 2,847. |
| `test_core/operators/test_several_items.py` | 1,595 | ITL-1236 tests across items, roles and column layouts. Async/sync unary column order and row-key parity each collect 549. |
| `test_core/operators/test_large_normalization.py` | 1,570 | Arrow type and input route. Job normalization versus the plain route alone collects 864. |
| `test_core/operators/test_async_sync_equivalence.py` and `test_record_batch_execution.py` | 1,013 and 800 | Operator, source shape, layout, empty input and route, including the batch channel. |
| `test_databases/test_delta_add_time_property.py`, `test_append_parity.py` and `test_logical_identity_appends.py` | 579, 394 and 335 | Arrow type and shape sweeps, connector and wrapper paths, type identity and rejection grids. The Delta acceptance sweep alone collects 576. |
| `test_docs/test_doc_samples.py` | 70 | 40 page-level sample runs and 30 harness/content checks. All docs tests collect 204. |

Several-item coverage also lives in the function pod, source, stream-method,
data-tag and binding suites. Some permutations are loops inside a single
item. For example, `test_group_by_arrow_values.py` iterates all 720 orders of
six rows in one test. Count these by their phases and duration before deciding
whether to sample. Distinguish generated examples from explicit
`@example`s. There are nine specification Hypothesis items with 50 examples
each, two Arrow record-ID items with 1,500 and 500, and nine observer
path/mode items with 12 examples and four explicit examples each.

Main CI emits `--durations=20`. The nearby PR log shows a many-batch source
case at **104 s**, six 2,000-node chain cases at **66–89 s** each, async
fan-out at **38 s**, a 10,000-row warning test at **35 s**, an order/hash-seed
subprocess test at **19 s**, and the 1,500-example Arrow record-ID case at
**16 s**. The workflow commands produce coverage XML and do not currently
produce per-case JUnit. The PostgreSQL, specification and dependency-range
hash jobs lack the main job's `--durations` option. The public Actions metadata
supplied current job and step timestamps. Downloading raw logs for that main
push returned HTTP 403, so the per-case figures come from the available nearby
PR log. [Main workflow](../../../.github/workflows/run-tests.yml)
[Nearby PR checks](https://github.com/metamorphic-labs/orcapod-python/pull/705/checks)

## Profile design

Add `--test-profile=quick` and a registered `quick` marker. Plain pytest keeps
the full behavior and existing marker semantics. Quick mode uses a reviewed
file/function inventory so it can avoid importing full-only files, and marks or
selects representative cases within shared files. Load the option where it
works for both main and specification paths. Use deterministic parameter
generation in quick mode for the largest shared grids. During a transition,
`pytest_collection_modifyitems` can emit deselections and report the inventory,
and collection time should decide which generators need to move earlier.
Keep standard explicit file/node selection available for targeted full runs.
Report the profile and selected/deselected counts. Verify identical quick
node IDs across xdist workers and across two hash seeds for the same checkout.

- Retain small end-to-end regressions, failure cases and contract tests. Keep
  all executable doc pages. Start from the operator and source/stream
  registries exercised by `test_order_invariance.py`, and require actual
  passing executions for each applicable kind. The registry-completeness tests
  alone only check the fixture inventory.
- For an expensive grid, list named semantic axes and required sentinels.
  Select fixed boundary rows first, then greedily cover valid uncovered
  pairs of axis values with a canonical order or SHA-256 tie-break on a
  stable, explicitly named case ID. Review higher-order interactions as
  named sentinels. Include each backend and each genuinely distinct sync,
  async, batch-channel and read/load route. For example, retain a duplicate
  key with reversed completion on both in-memory and Delta stores for
  alignment, and include no-row, populated and persisted/readback variants
  across the output-schema families. Keep a synthetic or live smoke of each
  supported connector according to its existing infrastructure requirements.
- Preserve several input items in quick coverage where the API takes several.
  Keep at least declared and nontrivially reordered cases where order is
  invariant, a tied/duplicate or null case where pertinent, and order-sensitive
  controls where order changes identity. For a loop over permutations, use
  declared, reversed and rotation or a named adversarial order, so each
  item appears early and late. Keep exhaustive permutations, seeded
  schedules, grid products and large stress fixtures for full. A failure
  reproduced only by a large fixture stays in the quick set until a smaller
  reproduction catches it, or the team explicitly accepts the delay.
- Give slow stress cases smaller quick counterparts with the same assertion
  or failure path. Keep the deep chain and diamond stress tests, high-cardinality
  reorder and fan-out, and long cross-process repetitions in full. Keep an
  execution and an identity assertion on a smaller deep graph, a small
  multi-batch fan-out and a multi-process identity sentinel in quick.
- Use a deterministic Hypothesis quick profile with 10 generated examples
  and readable reproduction output. Keep explicit examples and add fixed
  representatives for key classes. Move the few explicit `max_examples`
  settings to a shared per-test helper for profiled cases, because a global
  profile does not override them. For the record-ID properties, use 50 and
  25 generated examples in quick and 1,500 and 500 in full. Keep the observer
  property at 12 plus its explicit examples. CI retains the entire
  specification job with its current 50-example settings. Preserve current
  full-profile budgets, test names and assertion meanings.
- Run the whole locked golden and hash-label contract in a separate PR job,
  using explicit paths so it avoids main collection. Include the golden
  directory, hash-label and labelled hash tests, type-annotation goldens and
  the release-tag checks. Install all extras, including optional golden
  dependencies, in the locked job and in the full main/release jobs. Treat
  missing optional packages, any golden skip/xfail, or a missing golden ID
  as failures in those jobs. Keep the two fresh dependency-range jobs whole
  under their existing optional-package contract. A missing optional package
  there does not stand in for locked coverage. Local quick runs default to the
  behavior profile. Developers can run the complete locked hashing contract
  directly for hashing changes.

## Expected wall time per PR job

The table uses runner wall time from start through completion, including
setup/install and teardown. Queue time is outside job execution and will also
be reported in the rollout. Rows that keep their current commands use the
observed Dec 4 main job as their PR estimate on the same runner class. The two
new profile rows are projections.

| PR job | Existing main job wall | Proposed PR job wall and basis |
| --- | ---: | --- |
| Tests (3.13) | 26:09 | **3:20–6:20**. Allow 34 s outside pytest, 15–45 s for quick collection with early filtering, and roughly 2:30–5:00 for selected execution and worker imbalance. |
| Locked golden and hash-label contract (3.13) | Included in Tests | **1:40–3:15**. Allow 30–45 s setup and reporting, 10–30 s collection, and 60–120 s execution on four workers. The historical proxy is 44 s under ideal balancing. |
| Specification tests (3.13) | 1:08 (25 s test step) | **About 1:08**, whole suite. |
| PostgreSQL tests (3.13) | 2:42 (108 s test step) | **About 2:42**, whole suite with service startup. |
| Hashing, highest (3.13) | 3:24 (185 s resolve/test step) | **About 3:24**, whole job. |
| Hashing, lowest-direct (3.11) | 3:22 (183 s resolve/test step) | **About 3:22**, whole job. |
| Ruff and basedpyright | 2:35 | **About 2:35**, whole lint job. |
| Build the site | 0:51 | **About 0:51**, whole PR build. Publish runs on main. |
| License check | 0:25 | **About 0:25**, remains upstream of Tests; include it in PR critical path. |
| Dependency review | Skipped on main | **Under 1 minute of runner time** as a provisional budget for the existing action. Measure it on PRs where it is enabled. |
| Live SpiralDB integration | 23:28 | Main push and release verification only, with the existing service setup. |

[Main and hashing jobs](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088511)
[Specification](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088300)
[PostgreSQL](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088279)
[Lint](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088281)
[Docs](https://github.com/metamorphic-labs/orcapod-python/actions/runs/47293088340)

The cost model uses the elapsed time between results on each of four xdist
workers in PR #705 as a proxy for worker time. It charges time to the next
result on that worker, so setup, idle gaps and log buffering can affect the
attribution. The locked hash contract had 3,078 results and **177
worker-seconds**. Keeping 204 docs results cost **171 worker-seconds**.
A deterministic sample of one case per function and up to four functions
per file, plus docs, came to **2,421** results and **831 worker-seconds**
(208 s at perfect four-worker balance). At eight functions per file it
came to **4,225** results and **1,078 worker-seconds** (269 s). These are
sizing samples. The actual quick set will substitute named representatives
and spend more cases where the coverage inventory requires them. Keep the full contract even if that
job takes longer than the main 10× stretch target.

A roughly 10× main-step result requires **154–163 s**, including collection.
At 25 s for collection and four workers, that leaves about **520 worker-s**
and less if there is a long tail. The four-functions sample with docs used
831 worker-s. Replacing measured stress outliers, reducing
property example counts and generating small grids before collection are
needed to reach the stretch goal. If docs still dominate the core step,
move the entire docs test subset to its own PR step in the site job and
measure that job against the same ceiling. The initial estimate meets the
10-minute ceiling and puts the typical PR critical path around **4–7 minutes**
before queue time. Use measured profiles to judge the stretch goal.

## CI and acceptance

1. On every PR update, run the quick behavior and locked hash contract jobs on
   Python 3.13, plus the existing specification, PostgreSQL, both
   dependency-range hashing, lint, license and documentation checks. Run the
   same test jobs for a merge-queue candidate if merge queue is enabled.
2. On `main` pushes and releases, run the complete main, specification,
   PostgreSQL and hash matrices on their existing supported interpreter
   combinations, plus the live integration where configured. Release
   currently runs the main suite directly. Wire the other full jobs into the
   release gate or require green full results for the exact immutable release
   SHA. A quick result cannot satisfy the release workflow's existing test
   bypass. Keep release-tag comparison and golden guard checks in full.
3. For rollout, record wall time per job, collection time, JUnit with setup,
   call and teardown timings, and branch-coverage JSON for quick and full.
   Add `--durations=20` in the smaller suites. Compare three paired runs at
   identical SHAs, runner class, worker count, extras, coverage settings and
   cache conditions. Collect at least one cold-cache pair. Use disposable
   artifacts and keep full coverage as the Codecov baseline while quick data
   is used for comparison. Keep the initial shadow runs on normal main
   pushes or approved capacity.
4. Compare the union of equivalent quick components against full on Python
   3.13, with service tests compared in their own environments. Inventory
   covered source modules, exported operators, source/stream kinds, backend
   types, execution routes, golden IDs and hash-label checks. Require every
   module with full coverage to record a quick hit unless it requires a
   named full-only environment, and investigate any module with a material
   per-module branch loss. Start with aggregate thresholds of **95% of
   full-covered lines** and **90% of full-covered branches**, plus a passing
   case for every applicable kind and identical golden/hash-label sets.
   Record exceptions and their reason beside the quick inventory.
5. Validate failure detection with representative historical regressions
   involving reordered keys, sync/async discrepancies, empty schemas,
   backing-store round trips and changed hash labels. The quick set should
   fail on a deliberately restored fault in each category in a disposable
   checkout. Confirm full collects the old IDs and still runs exhaustive
   cases. Enable the PR gate only once representative paired runs satisfy
   coverage and each PR job stays below 10 minutes, including setup.

## Reproduce the inventory

From the repository root, with the test dependencies installed, run these
collect-only commands in sequence. Clearing `addopts` makes pytest emit one
node ID per line. Explicit paths and marker filters mirror the suite
boundaries in CI.

```sh
uv run pytest -o addopts='' --collect-only -q -m 'not postgres' tests/ >main.txt
uv run pytest -o addopts='' --collect-only -q test-specification/ >spec.txt
uv run pytest -o addopts='' --collect-only -q -m postgres --postgres tests/ >postgres.txt
uv run pytest -o addopts='' --collect-only -q -m 'not postgres' tests/test_hashing >hashing.txt
uv run python docs/dev/scripts/itl_1971/count_collection.py main.txt spec.txt postgres.txt hashing.txt
uv run python docs/dev/scripts/itl_1971/count_collection.py --by-file main.txt spec.txt postgres.txt hashing.txt
```

For counts under both CI hash resolutions, append `--collect-only -q -o
addopts=''` to each existing dependency-range command and feed the resulting
logs into the same inventory script. To reproduce the historical worker time
proxy, pass a single timestamped verbose xdist log to
`uv run python docs/dev/scripts/itl_1971/estimate_ci_cost.py JOB_LOG`.
