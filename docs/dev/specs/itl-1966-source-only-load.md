# Load a saved pipeline job as sources (ITL-1966)

`PipelineJob.load(path, database=None, *, result_database=None, read_only=False)`
keeps the existing `PipelineJob` return type. With `read_only=True` it returns a
separate `SourceOnlyPipelineJob`, exported alongside `PipelineJob`. A separate
class exposes stored sources without the binding and execution interface of a job.

The view exposes `name` as the saved name tuple and `labels` as all saved node
labels in saved order. Its read-only `nodes` mapping contains derived sources for
function nodes with a saved run key and attached result bindings and operators
with an existing cache table. Availability uses saved keys, bindings and table
metadata. Rows are read on demand.
`unavailable` maps excluded labels to reasons, including source slots, side-effect
nodes, functions with no saved run key and operators without a cache. It also
explains when a job name cannot form a default derived source ID. Looking up an
excluded label in `nodes` raises `KeyError` with
`Node '<label>' has no stored results: <reason>`.
An unknown label raises `KeyError(label)`. Reading a present source whose store
has no matching rows raises `RuntimeError` naming the label. Existing schema and
storage validation failures retain their types and identify the affected label.

## Stored reads and execution

Use the saved job's descriptors and database bindings. Share the existing load
validation and database overrides, including separate result databases. In this
mode skip reconstructing original source bindings and operator implementations.
Function nodes already load without their function. Build each supported value
through the same stored-result derivation as the node's `as_source()`. A stored
source uses the saved hash and declared schema for its identity and can feed
another job. Read Arrow field metadata at every depth from the stored schema on
demand, while keeping the saved field declarations and dropping storage annotations.
Preserve provenance, source IDs and the most recent readable row per lineage.
For operator nodes use the existing stored output lookup for the saved run key
and data context. A matching cache works for both LOG and REPLAY. The saved
blueprint does not encode the cache mode, so availability comes from the stored
rows. The saved file format and storage layout stay the same.

`view.run(...)`, `view.run_async(...)` and `view.nodes[label].run()` raise
`RuntimeError("A source-only pipeline job cannot run")`. The view's run methods
also refuse `load_only=True`. Loading and source reads make no writes to any
table in any database. The view and its sources expose no backing node, binding
or execution graph and never install stored rows as current-run output. Loading
can create a missing local Delta directory (ITL-1967).
Normal loaded jobs continue to show their current run on direct node reads.

## Provisional API and repository loading

On constructing the view call `warn_provisional_use` with the feature name
`"PipelineJob source-only load"` and `record_identity=False`. This emits
`ProvisionalHashWarning` once per process for the API, independently of the
existing `DerivedSource` warning and identity rules. List the API with the other
provisional features in `CLAUDE.md` and mirror it in `.zed/rules`.

ITL-1965 can expose `PipelineRepository.load(name, ..., read_only=True)` with
the same return type. After selecting the publication by name and version, it
passes the saved job text, database overrides and `read_only` into the same loader the
file API uses. Publication selects the saved definition. Its results still come
from the databases named by that definition or the supplied overrides.

## Verification

- Through the public loader, compare several function and cached operator
  outputs to the original nodes' `as_source()` tables on in-memory, Delta and fake
  keyed SpiralDB databases. Exercise unavailable nodes on SQLite, whose connector
  cannot store the timestamp in either output layout. Cover LOG and REPLAY, string and tuple job names,
  and at least two tag and two data columns. Compare rows with `all_info=True`
  and compare Arrow metadata explicitly. Exercise data-tag permutations, multiple
  versions of a stored lineage, downstream use on both execution paths and the
  result database override.
- Save a job and its expected results, remove its function module and source
  data, then load in a fresh subprocess using persistent storage. Compare rows,
  provenance values and Arrow metadata. Verify source and operator factories
  are skipped, and the database receives no write calls.
- Check all labels are listed, unknown labels raise `KeyError`, unavailable
  labels raise with their names, and every exposed `run` entry point refuses.
  Check the provisional warning at load time and the normal loader's current-run
  behavior. Add an executable example in `docs/concepts/pipeline-job.md` and
  `changelog.d/ITL-1966.md` during implementation.
