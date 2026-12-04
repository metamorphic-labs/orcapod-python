# Pipeline repository (ITL-1965)

A pipeline repository publishes and retrieves saved `PipelineJob` snapshots using
any record-storing `ArrowDatabaseProtocol` implementation. The repository database
holds the saved job text and publication metadata. The job's own database bindings
still determine where its node results live.

## Public API

Define `PipelineRepository` and the immutable `PipelinePublication` dataclass in
`orcapod.pipeline.repository`. Export both from `orcapod.pipeline` and `orcapod`,
alongside `PipelineJob`.

```python
@dataclass(frozen=True)
class PipelinePublication:
    name: tuple[str, ...]
    version: int
    published_at: datetime

class PipelineRepository:
    def __init__(self, database: ArrowDatabaseProtocol) -> None: ...
    def publish(self, job: PipelineJob) -> PipelinePublication: ...
    def list_pipelines(self) -> list[PipelinePublication]: ...
    def list_versions(self, name: str | tuple[str, ...]) -> list[PipelinePublication]: ...
    def load(
        self,
        name: str | tuple[str, ...],
        database: ArrowDatabaseProtocol | None = None,
        *,
        version: int | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
    ) -> PipelineJob: ...
```

- `publish(job)` uses the job's current `name`. It raises `ValueError` if the
  name has no components or an empty component. The usual default `("pipeline",)`
  is a name. Save errors propagate and leave the repository untouched. A database
  that explicitly discards records is refused on publication.
- `list_pipelines()` returns each name once, with its highest version and that
  publication's UTC timestamp. It sorts by name tuple and returns `[]` for an
  empty repository. `list_versions(name)` returns that name's publications in
  ascending version order, or `[]` if the name is unknown.
- `load(name)` loads the highest version. `load(name, version=N)` loads that
  version. An unknown name or version raises `KeyError` identifying the requested
  name and version where applicable. An explicit version must be a positive
  integer. Invalid names and version arguments raise `ValueError`.
- `load` uses the same database overrides, binding rules and validation as
  `PipelineJob.load`. Pass the original in-memory results database or the
  appropriate connector database explicitly when needed. Loaded jobs read stored
  results and may run only with `load_only=True`.

## Stored table

Use one table at `("_pipeline_repository", "prdb_v1")` relative to the supplied
database view. Callers can use `database.at(...)` for separate repositories. Declare
`PIPELINE_REPOSITORY_SCHEMA_VERSION = "prdb_v1"` in `system_constants.py` and register
it in `contexts.stored.CURRENT_LAYOUTS`. Open only the current layout path.

| Column | Arrow type | Meaning |
| --- | --- | --- |
| `__record_id` | `large_binary` | Database key for one publication |
| `pipeline_name` | `large_string` | Canonical JSON array of name components |
| `version` | `int64` | Version, starting at 1 for each name in the current data context |
| `published_at` | `timestamp[us, tz=UTC]` | UTC time recorded when publishing |
| `saved_job` | `large_string` | Full text produced by `PipelineJob.save` |
| `__data_context` | `large_string` | Repository writer's current default data context key |

Every field is non-nullable. Use `contexts.stored.with_data_context` to add the
context column. A string name is one component, so `"sales"` and `("sales",)`
identify the same name. `"sales/daily"` and `("sales", "daily")` identify distinct
names. Encode the tuple as compact, ASCII-escaped JSON. Preserve case, component
order and whitespace. Names are values in the table and never become table path
components. The record id is the UTF-8 encoding of a compact, ASCII-escaped JSON
array `[context_key, name_components, version]`, where `name_components` is a
nested array. The context in the key lets rows from different contexts coexist.

Refresh the table before looking up publications. Metadata reads filter by
`__data_context` and, for one name, by `pipeline_name`. They request only the
metadata columns. An exact load uses the database record key and checks the row's
context. Listing and loading use read-only database operations, including when the
table has never been created. They perform no flush, table creation, or metadata
write, so a repository can be read through a viewer grant. The table is created
by the first successful insert. Publish reads the
highest version for the name, adds one row through the database protocol, and
flushes it before returning. Version order determines the latest publication even
when publication clocks tie or move backwards.

Each name has a single publisher at a time. Concurrent publication of the same
name is outside the first version of this API. The database protocol allocates
no atomic per-name sequence.

## Shared saved-job format

`PipelineJob.save` currently writes indented JSON. Store that exact text, which
is also valid YAML 1.2, in `saved_job`. Extract the existing job text writer and
reader into private shared code. File save writes the same text the repository
stores, and both file load and repository load pass their text through the same
parser and reconstruction logic. Keep the public file signatures and file format
as they are. The repository adds publication metadata outside the saved text and
stores no copies of source data or node results. Read-only database opening and
sharing are outside this spec.

## Duplicate publication decision

| Option | Consequences |
| --- | --- |
| Refuse a repeated name | Uses the existing insert semantics, but callers need to choose a new name each time they publish an update. |
| Replace the previous row | Keeps one row per name and bounds storage. A portable replacement would require a new operation on `ArrowDatabaseProtocol`. Previous publications would be lost. |
| Append a version | Uses the existing insert operation. A name stays stable across updates, previous publications stay available, and storage grows with every publication. |

The developer selected append when the job differs from the name's latest
publication. Publishing the same job as the latest publication returns the
existing metadata, including its original timestamp, without writing or
flushing. A job that matches only an older publication gets a new version.
Earlier versions remain available by number.

## Whole-job hash proposal

The existing run snapshot hashes the sorted content hashes of sink nodes in the
execution DAG and uses the first 16 hex characters in the run URI. It represents
the selected sinks' lineage and data state. It omits job and database configuration,
and node content hashes omit the name chain that distinguishes node labels. Node
hashes include the name chain and pipeline definition but omit bound input data.
Neither recipe covers the whole saved job. The saved form carries the graph and
labels, per-node identities and configuration, source bindings and their recorded
identities, database bindings, and saved run state.

Recommend hashing the canonical saved document. Parse the same JSON text stored in
`saved_job`, remove `orcapod_version` at the job and embedded blueprint levels, and
remove `run.run_id` and `run.expected_rows`. Retain both file format versions, the
rest of the blueprint and bindings, and `run.status`, `run.unbound_sources` and
`run.node_job_content_hashes`. Sort the blueprint's edge pairs, which describe
connectivity. Preserve arrays carrying declared argument, schema or key order.
Use `hashing.labelled_hash.canonical_json` so mapping insertion order and JSON
formatting do not affect the digest. Existing embedded hashes keep their labels.

Two saves of the same unchanged job in the same environment are expected to write
identical bytes. A save creates no timestamp or run id. A fresh run generates a
random run id, and its expected row counts are advisory. Save writes source
bindings in name order and writes the already-compiled graph's order. The file is
not a canonical encoding across independently built jobs. Source and database
paths are serialized as the existing bindings report them, so their saved path
text may differ across environments. The proposed hash preserves that text.

Changing a node label, saved source binding, or saved job or result database
binding should create a version because the loaded job may expose different nodes
or read different data. This includes changed bound content when its source or
node identity is present in the saved form. Switching between in-memory database
objects with identical saved configurations is indistinguishable to the saved
form. Changes confined to the advisory fields above, runtime-only state outside
the file, or the timestamp the repository assigns should leave the version alone.

Proposed algorithm `PIPELINE_JOB_PUBLICATION_HASH_LABEL = "pipeline_job_publication_v1"`
in `orcapod.pipeline.repository`, beside `_publication_hash`. Its digest is
SHA-256 of the canonical UTF-8 JSON bytes of the document defined above. Store
`ContentHash.to_string()` in a new non-null `job_hash: large_string` column, with
the same `prdb_v1` layout because it has never shipped. Add a label and a producing
site entry to the inventory in `docs/reference/hashing.md`, identifying this as
the saved-job publication hash, and list `PipelineRepository.publish` as the
labelled-value write site. This recipe awaits approval.

## Verification

Through the public API, run and publish multiple named jobs on in-memory, Delta
Lake, SQLite and fake SpiralDB databases. Use fresh repository objects to check
listing, exact and latest version loads, and persisted node results. Include both
name forms, names that would collide if joined with a delimiter, repeated
publication, and unknown names and versions. Compare the stored text and load
behavior with the existing file API, including the `load_only=True` requirement.
Cover PostgreSQL if its existing fixtures support the same test with little setup.
On fake SpiralDB, record mutating calls and verify that listing and loading never
make any, both when the repository is empty and when it holds publications.
