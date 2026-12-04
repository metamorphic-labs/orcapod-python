# Load a saved pipeline job as sources (ITL-1966)

`PipelineJob.load(path, database=None, *, result_database=None, mode="job")`
keeps the existing `PipelineJob` return type. With `mode="source_only"` it returns
a `SourceOnlyPipelineJob`, exported alongside `PipelineJob`. Literal overloads
describe both return types. An unknown mode raises `ValueError` naming the value
and the two supported modes.

The view exposes `name` as the saved job's name tuple and `nodes` as a read-only
`Mapping[str, DerivedSource]`. Iterating the mapping lists every saved job node
label, including labels without results. `view.nodes[label]` reads and caches
that label's derived source on first access. An unknown label raises
`KeyError(label)`. An existing label without readable stored rows raises
`RuntimeError` with `Node '<label>' has no stored results` and a reason when known.
Source slots and side-effect nodes fail directly. An uncached operator, a missing
cache or result table, or a store with no matching rows fails when the label is
requested. Existing schema and storage validation failures retain their types
and identify the affected label.

## Stored reads and execution

Use the saved job's descriptors and database bindings. Share the existing load
validation and database overrides, including separate result databases. In this
mode skip reconstructing original source bindings and operator implementations.
Function nodes already load without their function. Build each supported value
through the node's `as_source()` implementation, preserving Arrow schema and
metadata, provenance, source IDs and the most recent readable row per lineage.
For operator nodes use the existing stored output lookup for the saved run key
and data context. A matching cache works for both LOG and REPLAY. The saved
blueprint does not encode the cache mode, so availability comes from the stored
rows. The saved file format and storage layout stay the same.

`view.run(...)`, `view.run_async(...)` and `view.nodes[label].run()` raise
`RuntimeError("A source-only pipeline job cannot run")`, including attempts with
`load_only=True`. Source reads perform only stored reads. The view exposes no
binding or execution graph and never installs stored rows as current-run output.
Normal loaded jobs continue to show their current run on direct node reads.

## Provisional API and repository loading

On constructing the view call `warn_provisional_use` with the feature name
`"PipelineJob source-only load"` and `record_identity=False`. This emits
`ProvisionalHashWarning` once per process for the API, independently of the
existing `DerivedSource` warning and identity rules. List the API with the other
provisional features in `CLAUDE.md` and mirror it in `.zed/rules`.

ITL-1965 can expose `PipelineRepository.load(name, ..., mode="source_only")` with
the same overloads. After selecting the publication by name and version, it
passes the saved job text, database overrides and mode into the same loader the
file API uses. Publication selects the saved definition. Its results still come
from the databases named by that definition or the supplied overrides.

## Verification

- Through the public loader, compare several function and cached operator
  outputs to the original nodes' `as_source()` tables on in-memory, Delta, SQLite
  and fake SpiralDB databases. Cover LOG and REPLAY, string and tuple job names,
  and at least two tag and two data columns. Compare rows with `all_info=True`
  and compare Arrow metadata explicitly. Exercise the result database override.
- Save a job and its expected results, remove its function module and source
  data, then load in a fresh subprocess using persistent storage. Compare rows,
  provenance values and Arrow metadata. Verify source and operator factories
  are skipped, and the database receives no write calls.
- Check all labels are listed, unknown labels raise `KeyError`, unavailable
  labels raise with their names, and every exposed `run` entry point refuses.
  Check the provisional warning at load time and the normal loader's current-run
  behavior. Add an executable example in `docs/concepts/pipeline-job.md` and
  `changelog.d/ITL-1966.md` during implementation.
