# ITL-1948 Discover stored function results

## Public API

`orcapod.discover_function_results(database, *, result_database=None) -> tuple[StoredFunctionResult, ...]`
lists committed function results for the current default data context in the supplied
database view. An entry exposes `pipeline_name` (the name relative to the supplied database, or `None`),
exact `pipeline_path` and `result_path` relative to their database views, `function_name`,
`function_major` (integer), `function_type` (full type ID), `node_content_hash`
(labelled `ContentHash`), and `arrow_schemas` (the tag and data schema pair). An optional
`pipeline_record_count` counts persistent pipeline records for that node and context when
already available from the listing read. This can include earlier revisions of an input.
`entry.as_source(*, pipeline_name=None) -> DerivedSource` opens the result as a root source. The listing is
ordered by pipeline name, function path and node content hash. A result table without
pipeline records cannot identify which inputs a job processed, so it cannot yield a source
entry. Pass the same `result_database` view when the job wrote results in a different
store or outside the supplied database view.

`Pipeline(name=...)` names a blueprint and has no database argument. Both it and
`PipelineJob(name=..., database=..., result_database=...)` normalize a string or
tuple name to a tuple in `pipeline/base.py:AbstractPipelineBase.__init__`. A
standalone `PipelineJob` chooses its own name, defaulting to `"pipeline"`.
`PipelineJob.from_pipeline` copies
the blueprint name through `from_invocations(..., name=pipeline._name)` and has
no name override. `job.as_pipeline()` likewise uses the job name. A separate job
created with `PipelineJob.from_invocations(..., name=...)` can choose a different
name. The store path is always scoped by
the running job's name and its database view. `PipelineJob._database_views` calls
`database.at(*name)` for the pipeline tables, then `.at("_result")` for results
unless `result_database` is supplied. An explicit result database is used as given.

Discovery takes the same database view the job was given and recovers the name from
the stored folder relative to that view. Different pipelines can use identical
relative function table paths within their respective job folders. The enclosing
job folder distinguishes them. A job named `daily` written through
`database.at("shared")` is named `daily` from that view and `shared/daily` from the
root. Opening from the original writer view with the default name reproduces the
live source exactly. A caller can use `entry.as_source(pipeline_name=...)` for a
surrogate. A root entry with `pipeline_name=None` requires a surrogate to open.

## Find and read the stored tables

Use `ArrowDatabaseProtocol.list_exact_table_paths()`, relative to the database supplied. Parse
positioned path components from the right, preserving arbitrary namespace depth and any
optional `instance:<node digest>` component. Both public paths are the exact listed
tuples. In-memory and supported Delta paths round-trip directly. The SQLite and
PostgreSQL catalogs store path components as registered, and the writable keyed
SpiralDB store returns the original paths from table identity records. These
capabilities preserve names containing `-`, `.` and `__`. Discovery rejects a
backend that cannot enumerate exact paths. This includes connector fallback
listings based on sanitized table names and local Windows Delta listings whose
directory encoding cannot distinguish literal exclamation marks from escaped
colons. Each database's existing ability to store the required Arrow fields
still applies. The ordinary shapes are:

```text
<namespace...>/<function>/<output schema digest>/v<major>/<type>/schema:<node pipeline digest>[/instance:<node digest>]/pdb_v2
<namespace...>/_result/<function>/<output schema digest>/v<major>/<type>/rev<N>/rdb_v1
```

Match the function URI components from the listed paths. The function name is the
`<function>` component and the function major, type major, result revision and table
layout each have their own components. Validate the type and its current result
revision through `declaration_for`. For an explicitly scoped result table inside the
supplied view or explicitly supplied result store, accept only a unique result
table containing every current result ID referenced by the node. A partial
intersection is insufficient. Report competing complete matches or a missing pairing. The context-taking function
path has a `side_effect_function` component and the result URI shape described by
`core/result_cache.py:context_result_path`. Apply its own grammar if it has a readable
pair. Side-effect logs are outside discovery.

The read-only setup already exists in
`core/nodes/function_node.py:FunctionJobNode.from_descriptor`, called by
`pipeline/job.py:PipelineJob.load`. Factor its read-only setup to take the validated
listed paths and resolved Arrow schema pair directly. The file loader keeps its saved
descriptor and source bindings. The discovery caller has neither a function nor
an upstream stream. Both use the same `_ResultDatabaseReader`, `get_all_records` and
`_fetch_joined_records`. Supply the stored node content hash so the read is filtered
to that node. In the content-hash-scoped case also verify that the row hash agrees
with the path's `instance:` component. Discovery passes a listed path through the
setup and never computes one from the identity of a reconstructed node.

The pipeline table stores user tags, including data-tags marked by
`core/data_tags.py:stored_data_tags`, and input system tags (`_tag_`). Columns
`_input_source_*` hold input provenance. They do not establish membership in the tag
or data schema. The other fields are `__data_id`, `__node_content_hash`, input and
output data hashes, context, computed and ephemeral flags, pipeline instance,
record and run IDs, and `__recorded_at`. Function outputs are the result table's user
columns, plus a corresponding `_source_*` token. The result cache owns the common
bookkeeping, and the data function type declaration owns the variation and execution
fields. The current Python function type also records `__pf_var_output_keys` on new
result rows. The data schema consists of fall-through data-tags in tag order followed
by result outputs. A data-tag is one column in the row and a field in both schemas.

Read committed rows through the required `ArrowDatabaseProtocol.get_committed_records()`
method. Pending writes
remain in the backend's queue throughout discovery and source reads. Both tables are filtered
through `keep_rows_of_data_context` and skipped contexts are reported. Report stale
function layouts by listed name using `contexts/stored.CURRENT_LAYOUTS`, including
older result revisions. They are never read as current. Validate the expected
bookkeeping, a unique and coherent column layout, recoverable data-tag marks, registered
logical types and complete lineage. If the backend cannot establish a role or type,
report the affected path and field and refuse the entry. A list operation failure
propagates `TableListingNotSupportedError`. For a known entry, `as_source()` reports an
`InputValidationError` when it cannot validate the data, or the existing database read
error when the store cannot serve it. A declared function output schema can also be
checked against the output schema digest present in the listed URI using the existing
schema hash recipe. No new stored column roles or types are needed.

The join uses the pipeline row's `__data_id` and the result ID exposed by the backend
under that column name. Result rows are shared across nodes, and neither the input
hash nor the pipeline record ID is a substitute for the result ID. The shared joins
take user arrays by Arrow row number to preserve types and values. Discovery can
read committed results reachable in its view. A process-local ephemeral result that
has disappeared supplies no output row, as with a loaded job. Report unreachable
persistent results through the existing reader.

## Identity and schema equivalence

Discovery calls the read-only stub's ordinary `as_source()`. This returns the same
provisional `DerivedSource` class and exercises its existing warning, schema logic,
lineage selection and provenance builder. Both construction and identity reads remain
covered by the existing `PROVISIONAL_SOURCES` rules.

| Attribute | Source and recoverability |
| --- | --- |
| Function and node information | Function name, declared output schema digest, function major and function type ID are in both paths. The node content hash is labelled binary in `__node_content_hash` and decoded by `ContentHash.from_prefixed_digest`. The job's step label is display information and is unnecessary for a source. |
| `source_id` | `DerivedSource.source_name` calls `derived_source_name(job_name, node_content_hash)`, and `RootSource.source_id` adds the versioned derived kind. The job name is supplied by `PipelineJob._compile_job` or the saved job loader. Discovery passes the pipeline folder relative to the supplied view, or the explicitly supplied surrogate to the same naming code. The boundary between a database prefix and the original job name is ambiguous in the stored path. |
| `content_hash` | `RootSource.identity_structure` hashes the full source ID, the pair of labelled Arrow schema hashes and empty key tuple. `DerivedSource.identity_structure` adds its default lineage-fold policy. Recover the schema inputs by reading the validated, typed tables. Use the shared identity code and the selected pipeline name. |
| `pipeline_hash` | A root source hashes its tag and data schema pair only. The path's `schema:` component belongs to the original function node and its upstream topology. It is available for stub setup but does not become the source hash. |
| Arrow schemas and roles | For a live node, `DerivedSource._empty_origin_table` gets the node's typed zero-row output. That takes tag fields from the input stream, result fields from the declared outputs, and the fall-through data-tag fields from the tags. For discovery use the same fields from the typed pipeline/result read and the stored marker for shared roles. Preserve the backend's reconstructed logical types, nested fields and large variants. Avoid inferring types from Python row values. |
| Nullability | Live source identity uses the zero-row schema's field flags. For displayed rows, `_fetch_joined_records` restores stored field flags and `DerivedSource._require_origin_types` compares all schema-hashed type details except top-level nullability. Therefore the example's stored flags give the same identity, while a store that lost the declared flags can be unsuitable for discovery even if a live job with the declarations could still read it. Never infer a required field from the absence of null values. |
| System-tag column names | `schema_utils.compute_schema_hash` derives the suffix from the Arrow schema pair and current context. `SourceStreamBuilder._attach_provenance` builds a new source and record system-tag pair. The original pipeline system-tag columns are inputs to the lineage instead. |
| Record IDs and result rows | `DerivedSource._read_lineage` reads the sorted, paired upstream system-tag columns and their values. `_select_origin_rows` selects the latest joined record per lineage by `__recorded_at` then result ID, rejecting unresolved ties. The derived record ID is the existing labelled lineage fold. Values and IDs are independent of the discovered pipeline name. |

When the discovered pipeline name and origin job name differ, the differing source attributes are
`source_name`, `source_id`, and `content_hash`. In the emitted tables the values of
the generated source-ID system tag and source-info tokens differ because they embed
that ID. Downstream node content hashes and stored entry, instance and record IDs
can consequently differ. `pipeline_hash`, system-tag column names, the generated
record-ID system tag and its values, user schema types and roles, user row values and
the data datagram's payload content hash remain equal. When the names match, the
provenance values and source content hash also match.

Exact live declaration order is not always recoverable from storage. Keep the stored row
presentation order and compare declared schema fields by name when the same shared table
was reused with a different live declaration order. Arrow schema hashing already follows
this rule. The evidence below reproduces the case. When backing table declarations have
lost schema information necessary for identity, report that loss instead of emitting a
source based on guesses.

## Recover the pipeline folder from the table path

The folder is the prefix before the function URI in the listed pipeline table path,
relative to the database supplied. The special `side_effect_function` component
belongs to the URI when the matched result uses the context-function layout. The
database view's base path can locate that marker when it lies at the view boundary;
it contributes nothing to the recovered name. Function-table layout versions, node
hashes and record keys stay the same. When the prefix is empty, discovery lists
the entry with `pipeline_name=None` and opening requires a surrogate.

The probe verified these cases on InMemory and Delta. `U` below denotes the existing
four-component function URI, `S` is the existing `schema:<digest>` component and
`I` is the optional `instance:<digest>` component.

| Job or store configuration | Pipeline table path from the store root | Result table placement | Recoverable name and availability |
| --- | --- | --- | --- |
| `PipelineJob(name="daily", database=db)` on the root | `daily/U/S/pdb_v2` | `daily/_result/U/rev1/rdb_v1` | The folder is `daily`, which equals the job name. |
| Job `daily` through `db.at("shared")` | `shared/daily/U/S/pdb_v2` | `shared/daily/_result/U/rev1/rdb_v1` | The root recovers `shared/daily`. `db.at("shared")` recovers `daily` and matches the live source. `db.at("shared", "daily")` lists an unnamed entry. |
| Explicit result view in the same root | `daily/U/S/pdb_v2` | `result_pool/U/rev1/rdb_v1` | The pipeline folder is `daily`. The root can see both tables, and the result view alone cannot find the job. |
| Explicit result database in a different store | `daily/U/S/pdb_v2` | `U/rev1/rdb_v1` in the separate store | The pipeline store contains `daily`. The result-only store contains no job name. Pass both original views as `database` and `result_database` to open it. |
| Named jobs sharing the root database | `daily/U/S/pdb_v2` and `weekly/U/S/pdb_v2` | `<job>/_result/U/rev1/rdb_v1` | Job names still scope all pipeline tables, even with no common prefix. |
| `PipelineJob(name=())` or a standalone `FunctionJobNode` attached to the root | `U/S/pdb_v2` | `_result/U/rev1/rdb_v1` | The pipeline folder is absent. The entry is listed and needs `as_source(pipeline_name=...)`. The live node needs an explicit source ID. |
| Named job with legacy `table_scope="content_hash"` | `daily/U/S/I/pdb_v2` | `daily/_result/U/rev1/rdb_v1` | The folder is still `daily`. The `instance:` suffix holds the node content digest; it carries no additional naming information. |

Unlike `database.at(...)`, opening a Delta database directly at a physical
subdirectory makes that directory the database root. The probe then recovers
`daily` when opened at the physical `shared` directory. When opened at the physical
`shared/daily` directory, no pipeline folder remains in the listed paths.
Discovery lists the latter entry as unnamed.

Listing and opening a source perform only reads. The read-only stub never resolves
or imports the original function. The end-to-end test compares every function node
of an ordinary pipeline and reads the same identities, rows, and provenance in a
fresh process after removing the pod module. User docs show a named job, a fresh
database reader and a listing/open example.

## Evidence

Run [the inspection script](../scripts/itl_1948/inspect_stored_job.py) with
`uv run python docs/dev/scripts/itl_1948/inspect_stored_job.py`. It executes a real job
on in-memory and Delta, then its database-only reader enumerates paths, inspects field
metadata and matches IDs. Delta is read through a separately opened handle. There are
four pipeline rows, two per node content hash, and two shared result rows. Both
backends returned required `large_string` and `int32` tags, a required `double` output,
a nullable `large_string` output and a required `orcapod.path` output. The stored
data-tag marker identified `run_key`; after removing the marker and splitting the
fields, both schemas equaled the reference source's identity schemas including field
metadata. The function node path's `schema:` digest began `8faf4964`; the derived
source's pipeline hash and the suffix of its system-tag names began `f912231a`.

On both stores, a job named `("outer", "inner")` over the root database and a job named
`"inner"` over `database.at("outer")` had the same node content hash, same stored paths
and unchanged row counts, while their default derived IDs began
`derived_v1:outer/inner:` and `derived_v1:inner:` respectively. The second job used
reversed tag declaration order. Its source's declared tag schema was reversed, while
both sources' pipeline hashes matched and the shared stored table stayed in the first
order.

With the equivalence harness, compare both names-equal and names-differ cases. Exercise
sync and async jobs, in-memory, Delta and the fake SpiralDB SDK, two node hashes in one
table, nontrivial schemas and data-tags, stale layouts and contexts, missing or invalid
metadata and missing IDs. Verify discovery through an instrumented read-only database
and compare sorted rows with generated provenance, allowing only the named ID-bearing
values to differ.
