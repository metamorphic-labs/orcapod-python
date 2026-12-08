# Load a published pipeline as a template (ITL-2074)

## Proposed API

```python
publication = publisher_repo.publish(publisher_job, name=("examples", "daily"))

job = reader_repo.load_template(
    publication.name,
    ver=publication.version,
    name=("reader", "daily"),
    database=reader_db,
)
job.run()
```

`PipelineRepository.load_template(publication_name, ver=None, *, name, database)`
selects the latest committed publication or a pinned version using the same
lookup as `load`. `PipelineJob.load_template(path, *, name, database)` takes a
saved job file. Both return a fresh `PipelineJob` through the same template
loader. The example assumes the input can be rebuilt and the function code is
installed. `name` and `database` are required keyword arguments. Omitting either
raises `TypeError`. Empty names and `database=None` raise `ValueError`. `name`
accepts a string or tuple of nonempty name components and must differ from the
saved job name. The caller supplies a fresh destination scope under their
control. Neither method takes `result_database` or `read_only`.

`Pipeline.load(path)` still loads a blueprint, which contains slot declarations
without concrete bindings. For a standalone blueprint, add `name=` to
`PipelineJob.from_pipeline(pipeline, *, name=..., ...)` as a keyword override of
its inherited name. Use the existing `sources=` argument for explicit bindings.

## Restore the definition and bindings

- Build a fresh graph from the embedded blueprint. Preserve labels, source slot
  names and schemas, edges, ordered arguments, pod and operator configs, and
  definition-level node settings. Seed capture state with the restored graph and
  initial bindings so `with job:` can add a step from an existing node. An
  initially unresolved slot's first successful bind establishes its initial
  binding for capture. Subsequent rebinds follow existing capture rules.
- Rebuild independent input sources from `bindings.sources` under the reader's
  authority. A derived source with a rebuildable independent origin can be
  restored. Missing source data, unavailable connectors, and inputs that no longer
  match the slot schema leave the slot unbound. Report the slot and reason using
  the ITL-2068 reporting convention and `job.unbound_sources`. A run skips
  dependent nodes until `job.bind(sources={...})` supplies a compatible source.
- A derived source over stored job results has no rebuildable origin. Leave its
  slot unbound, including when it is nested in a source wrapper. Recommend the
  same treatment for saved `CachedSource` bindings, whose usual loader can use
  the saved cache path and even replay from a proxy. Preserve the slots and safe
  input recipes for a subsequent save. Drop storage-bearing recipes excluded by
  this rule so a later load cannot reopen them. Readers can bind a fresh source.
- Share ITL-2073's restoration using `FunctionPod.from_config`. If the function
  cannot be imported, preserve its node and saved descriptor as read-only and
  warn with the label and reason. The new store starts empty, so this fallback
  has no stored function results to read. An unavailable operator or side-effect
  pod also stays read-only. A run that reaches a read-only node raises before
  execution and identifies the blocking node. Independent runnable branches can
  run through their node entry points. Extension, save, and publish preserve
  read-only nodes and their edges.

### Installed function code

`FunctionPod.from_config` imports the callable by its saved module path and
name. It uses the saved version and output keys and executes the installed body.
Loading adds no identity check. A function changed since saving can produce
different results or become incompatible with the saved definition. Document
this known limitation in the template workflow. ITL-2076 tracks the follow-up.

## Identity and storage

- An unchanged node's `pipeline_hash()` stays equal because it depends on the
  definition and declared schemas. Its `node_hash()` also stays equal because the
  slot names and their chain are preserved. The live `content_hash()` matches
  when the same source identities are restored, changes when a source identity
  changes, and is undefined for a branch with an unbound slot. Compute it from
  the new bindings. The publication's whole-job `job_hash` differs on
  republication because the hashed blueprint includes the new job name and the
  snapshot includes its own bindings. The run URI has the new job name even
  when the sink-content digest matches.
- Start with empty run state. Ignore saved run IDs, run content hashes, row
  counts, result paths used for stored reads, and both saved output database
  bindings. Do not open or probe the publisher's store. Use the normal fresh-job
  paths under `database.at(*name)` for node records, operator caches and logs, and
  `database.at(*name, "_result")` for function results. Relative suffixes can be
  equal, but the effective destination paths must be disjoint. Do not attach
  publisher-owned pod or data-function caches. No persisted operator
  output is loaded as input, and no cross-job capture is needed.
- Use the normal format and graph validation. Invalid publication selectors,
  malformed definitions or source configs, and graph conflicts fail with the
  existing exception types and file or publication context. Destination
  validation and write failures follow the fresh job's database rules. Loading
  makes no output table writes. Run, save, and publish act on the new job.

## Decisions for approval

- **API shape.** Recommend `repo.load_template(publication_name, name=..., database=...)`
  for a single call with distinct names and required destination arguments.
  `repo.load(publication_name, as_template=True, new_name=..., database=...)`
  is discoverable from `load`, but changes the meaning of `database` with the
  flag and needs a second name parameter. A two-step
  `repo.get_template(publication_name).create_job(name=..., database=...)` makes
  sense for a reusable template object and adds a step for the common workflow.
- Require a reader-owned, empty output scope. Reject overlaps detectable from
  saved output descriptors and backend view identity without opening the saved
  store. Document that the caller must avoid aliases or overlapping scopes the
  backend cannot identify. Keep separate result databases out of this entry point.
- **Cache-backed inputs.** Recommend leaving saved cache-backed inputs unbound
  in the first version. Later support could rebuild the origin with a reader-owned
  cache. Keep saved side-effect nodes read-only unless their restoration and safe
  destination binding are specified separately.

## Verification and docs

- Publish a synthetic graph over a reopenable source with function results and
  an operator cache. Load latest and pinned versions and load the same snapshot
  from a file. Assert labels, ordered edges, equal structural hashes, appropriate
  bound content hashes, and different effective paths and publication hashes.
  Instrument both stores to verify zero publication-store reads or writes and
  actual function calls in the new job. Exercise `with job:`, sync and async
  execution, save, and publish under the new name.
- Cover a missing destination argument, the saved job name, detectable scope
  overlap, missing publication/version, invalid config, and an unreadable saved
  output database. Cover in-memory and moved sources, schema mismatch, a
  reloadable derived source, and a cache around a derived job-result source.
  Verify unbound reporting, rebinding and extension, and safe save/reload.
- Cover import failure. Check the warning and preserved DAG, that attempts to run
  the blocked branch fail before writes, and that a restored descriptor remains
  publishable. Check that an importable callable with a changed implementation
  still loads from the saved config and runs the installed body. Keep normal and
  `read_only=True` loads covered.
- Add an executable example to the publishing section of `docs/concepts/pipeline-job.md`,
  update its saved-job and blueprint guidance, and add the implementation's
  changelog fragment. Explain that template loading imports publisher-specified
  code and opens the original input locations under the reader's authority.
