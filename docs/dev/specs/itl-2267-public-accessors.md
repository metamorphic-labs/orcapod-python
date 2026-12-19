# ITL-2267: public read-only accessors for source and job internals

**Issue:** ITL-2267 (follows ITL-2260, which added `PipelineJob.database`,
`PipelineJob.result_database`, `PipelineJob.publication` and
`PipelineRepository.publication`)
**Date:** 2026-12-13
**Status:** decided by the developer on 2026-12-15, item by item (section
[Decisions](#decisions-2026-12-15)); implemented in the same pull request. The sections after
the decisions are the proposal as reviewed, amended to match them.

## Decisions (2026-12-15)

The developer reviewed the proposal item by item. What is implemented:

1. **`CachedSource.cache_database -> ArrowDatabaseProtocol`**, read-only. `cached_source`
   stays the way to reach the wrapped source. `StreamProtocol.upstreams` and `producer` keep
   meaning pipeline-graph inputs only: `()` and `None` for every source, wrappers included.
2. **`DerivedSource.origin -> FunctionJobNode | OperatorJobNode | RootSource`**, read-only,
   always present: what was given at construction, or rebuilt on load; after a load a
   job-node origin is the node reopened from storage, not the writer's live node.
   `stored_result_origin` and `restored_result_origin` stay as they are (Q8); ITL-2318
   reconsiders them.
3. **`SpiralDBTableSource`**: read-only `project_id -> str`; read-only
   `table_identifier -> str`, SpiralDB's own full name `<project>.<dataset>.<table>`,
   documented as opaque display text callers never parse; method
   `service_address() -> str` (may open the connector; `RuntimeError` when closed; the
   sign-in error when no sign-in is available). **No** `dataset` and **no** `table_name`
   properties: the three-part split depends on the connector and the table format (another
   table format may name tables differently).
4. **Q9**: `service_address()` returns the normalized address, on the source and on
   `SpiralDBKeyedConnector.service_address()` (an existing method, changed), so two
   spellings of one address compare equal. Both docstrings say so.
5. **`SpiralDBKeyedConnector.project_id -> str`**, read-only, readable after `close()`. **No**
   `dataset` property.
6. **Q5**: `SpiralDBKeyedConnector.get_table_names()` returns only SpiralDB's own table
   listing (the catalog endpoint), reading no table: it no longer reads the dataset's schema
   table. It still leaves out the schema table's own name and still refuses a writable
   connector. New public method **`SpiralDBKeyedConnector.check_schema_table() -> None`**
   (behaviour below, for the developer to confirm in review).
7. **`SpiralDBTable`, `SpiralDBTables`**: nothing exposed (Q7). Read observers are ITL-2320
   (general, through connector protocol methods); not implemented here.
8. **`ConnectorArrowDatabase.connector -> DBConnectorProtocol`**, read-only; a view from
   `at(...)` returns the same connector; writing through it directly bypasses the database's
   buffering and checks and is not supported. Its four undocumented read methods
   (`get_all_records`, `get_record_by_id`, `get_records_by_ids`,
   `get_records_with_column_value`) get Google docstrings, so they appear in the API
   reference.
9. **Job nodes**, on the concrete classes only (no shared protocol, no base-class member:
   the stores differ in nature). All are `None` until databases are attached.
   - `FunctionJobNode`: read-only `pipeline_database` (pipeline records) and
     `result_database` (function results; by default `pipeline_database.at("_result")`;
     not the ephemeral database and not a database a pod carries).
     `ephemeral_result_database` becomes a read-only property (Q6), set only through
     `set_ephemeral_database`.
   - `OperatorJobNode`: read-only `cache_database` (its output cache; written only under
     `LOG` / `REPLAY`; `cache_mode` exists).
   - `SideEffectJobNode` and `SourceJobNode`: nothing.
10. **Dropped**: `PipelineJob.written_databases()` and `pending_flush_databases` (Q4). The
    destination policy is the caller's, and "everything a run writes" is not a defined
    property (the walk relies on private attribute conventions). ITL-2321 designs a
    write-destination policy.
11. **`PipelineJob.to_json() -> str`**: exactly the JSON document `save(path)` writes
    (raises `RuntimeError` as `save` does after an interrupted change). Not `saved_text`.
12. **`PipelineRepository`**, replacing Q1 and Q2's proposals (no `saved_job_text`, no
    `load_text`, no `publish(saved_text=)`, no `expected_json`):
    - `publish(job, ..., validator=None)`: Orcapod builds the JSON document it will store
      (run restrictions stripped, or kept with `keep_restrictions=True`), calls
      `validator(document)`, then stores exactly that document. A raise publishes nothing
      and propagates unchanged; the return value is ignored.
    - `load(name, ver=None, ..., validator=None)`: Orcapod reads the publication's stored
      JSON document, calls `validator(document)` before rebuilding any source or database,
      then loads exactly that document; a raise rebuilds nothing. The job keeps its
      `publication` record. Full and `read_only=True` loads alike.
    - read-only `database -> ArrowDatabaseProtocol`, where publications are kept.
13. **Errors (Q3)**, replacing `SourceTooLargeError` (SpiralDB-only, recently added, barely
    used: removed, no alias). Defined beside `SpiralDBTableSource`, exported from
    `orcapod.sources`:
    - `SpiralDBReadTooLargeError(ValueError)`, the base, with read-only
      `source -> SpiralDBTableSource` (always set);
    - `SpiralDBTooManyRowsError(SpiralDBReadTooLargeError)`: a read would return more than
      `max_rows` (what `SourceTooLargeError` was);
    - `SpiralDBScanTooLargeError(SpiralDBReadTooLargeError)`: moved from `orcapod.errors`
      and re-parented.
    Messages are unchanged; callers add context with `add_note`.

Not changed: `RootSource`, `SourceJobNode`, `OperatorJobNode.cache_mode`, `StreamProtocol`.

### Second round (2026-12-15): the downstream requests

The developer decided the downstream library's further requests the same day. Added:

14. **`PipelineRepository.read_json(name, ver=None) -> str`**: the stored JSON document of
    one publication (the latest when `ver` is `None`), exactly the text `load` rebuilds the
    job from and its `validator` is given. A later publish never changes an earlier
    version's text. The same errors as `publication`: `KeyError` (no such name or
    version), `ValueError` (an invalid name or version), `RuntimeError` (the stored
    publication cannot be read; `load` now raises the same when the stored document is
    not text).
15. **`orcapod.databases.spiraldb_keyed.default_service_address() -> str`**, a module
    function exported from the package: the normalized address of the SpiralDB service a
    source or connector with no saved `server.url` override connects to now, normalized as
    `service_address()` is. It makes (or reuses) the process's spiral-sdk client for that
    address and reads nothing from the service. It raises what a connector raises there:
    `SpiralDBSignInError` with no sign-in, `ImportError` with no spiral-sdk.
16. **`SideEffectJobNode.invocation_log_database -> ArrowDatabaseProtocol | None`**,
    read-only: the database the node keeps its invocation log (`tdb_v2`) in; in a job the
    view `job.database.at(*job.name)`; `None` until databases are attached. Named for what
    it holds, not `pipeline_database` (decision 9 still gives the side-effect node no
    `pipeline_database`). A load-only run delivers nothing, so it neither reads nor
    writes the log; the accessor still gives the same database.

Declined:

- An error-advice hook (a process-wide way to add advice to Orcapod's errors): a design
  question, ITL-2324. Callers keep catching the error and calling `add_note`.
- Accessors on `SpiralDBTable` and `SpiralDBTables`: ITL-2320 (read observers through the
  connector protocol), as decision 7.
- `check_schema_table()` returning the listing, and `get_table_names(check=True)`: the
  listing and the check stay two separate calls.

Confirmed: `check_schema_table()` stays explicit only; Orcapod never calls it itself
(decision 6's implementation note).

### Implementation notes for review

- **`check_schema_table()` (decision 6), as implemented.** On a plain connector it reads
  SpiralDB's listing of the dataset and, when the dataset holds a schema table, the schema
  table itself. It raises `TableSchemaError` when the schema table cannot be read in full
  or is not complete, and warns (`UnrecordedTableSchemaWarning`, once per dataset and set
  of tables in the process, as before) about tables the schema table records that the
  dataset no longer holds. It raises `RuntimeError` on a closed connector and refuses a
  writable one (`ValueError`), as `get_table_names` does: a writable dataset's schema
  table is kept by `ConnectorArrowDatabase`. Orcapod never calls it itself. Opening a
  table (reading its recorded schema) already reads the schema table and refuses an
  incomplete one, which is the half of the check that needs no listing; the gone-table
  warning needs SpiralDB's listing, which a table open does not read, so it is issued only
  by an explicit `check_schema_table()`. A listing (`get_table_names`) calls neither.
  Confirmed by the developer on 2026-12-15 (second round, below): the check stays
  explicit only.
- **The scan refusal inside the connector.** `SpiralDBTable.scan_batches` (internal) raises
  the connector module's own `ScanBudgetExceededError(ValueError)`;
  `SpiralDBTableSource` raises `SpiralDBScanTooLargeError(str(error), source=self)` in its
  place, so the connector takes no source only to name it in an error (the no
  message-only parameters rule) and the message is unchanged.
- **Node databases in a job** are the job's views: a node's `pipeline_database` (and an
  operator's `cache_database`) is `job.database.at(*job.name)`; a function node's
  `result_database` is `pipeline_database.at("_result")`, or the job's separate result
  database itself when it has one.
- **The validator on publish** is called once per `publish`, before anything is written,
  with the document the call stores: the freshly built one, or, when a failed earlier
  attempt of this publish is written again, that attempt's document (the one stored). It is
  called outside the repository's write lock. Publications are compared without run
  metadata (run id, status, row counts, package versions), so the publication `publish`
  returns can be an equivalent one whose stored document differs from the candidate: one
  that already exists (nothing is stored), or one another publisher stored first at the
  chosen version. Its stored document is then given to the validator too, before it is
  returned (a review finding on this pull request), so every publication `publish` returns
  stores a document the validator passed; a raise refuses the publish and leaves the
  equivalent publication as it is.
- **Entry references.** A `SpiralDBTableSource` records its service address in the entry
  references it reads (`SpiralDBEntry`, provisional); that address is now the normalized
  one. Every consumer of it already normalized (`client_for_service`,
  `require_trusted_service`).

## Overview

A downstream library reads Orcapod private attributes and private module functions to find
out where data lives (which database, which SpiralDB project, dataset and service), what a
source wraps, and to load or publish a job from a document it has checked. Private names can
change without notice. This document proposes, for each need, a public read-only accessor,
or a reason not to expose the internal together with a narrower public operation.

The proposal follows the issue's rules: read-only accessors, documented in the API
reference, tested through the public interface, and no alias for any private name
(pre-0.4.0 rule).

How this document is organized:

1. [What the downstream library reads](#1-what-the-downstream-library-reads): the verified
   list, with the needs the issue names and the ones found beyond it.
2. [Needs to accessors](#2-needs-to-accessors): one table, the summary to approve.
3. [Per class: existing and proposed interface](#3-per-class-existing-and-proposed-interface):
   for every class involved, its whole existing public interface (generated from the code)
   and the proposed additions.
4. [Internals not to expose](#4-internals-not-to-expose), with the narrower operation.
5. [Questions and their answers](#5-questions-and-their-answers-2026-12-15).
6. [Out of scope](#6-out-of-scope-observed-in-passing): observed in passing, for follow-up
   issues.

### How the existing interface tables were made

Each table lists every member defined on the class itself whose name does not start with
`_` (methods, properties, class attributes), with its signature and the first paragraph of
its docstring. Members a class inherits are listed under the base class that defines them.
The column **API ref** says whether the member appears in the published API reference:
`yes` when the class has a `:::` line in `docs/api/*.md` and the member has a docstring
(the rule `scripts/docs_site_api.py` applies); `no` means public by name only. Public
instance attributes set in `__init__` are not visible to that scan; the ones that matter
here are listed by hand under their class. The general stream interface (`StreamBase`:
`join`, `select_data_columns`, `as_table`, ...) is not repeated; no need below touches it.

## 1. What the downstream library reads

Verified read-only against the downstream library's current source. Every private access on an Orcapod object or module:

| # | Private name read | Where in Orcapod | What the library uses it for | In the issue |
|---|---|---|---|---|
| R1 | `CachedSource._cache_database` | `core/sources/cached_source.py` | The service address of the cache database of an input | yes |
| R2 | `CachedSource._source` | same | Walk through a cache to the source it wraps | yes |
| R3 | `DerivedSource._origin` | `core/sources/derived_source.py` | Walk from a derived source to its root origin | yes |
| R4 | `job node._pipeline_database` (by `getattr`) | function, operator and side-effect job nodes | List every database a compiled node writes | yes |
| R5 | `FunctionJobNode._cached_function_pod.result_database` (by `getattr`) | `core/nodes/function_node.py` | The node's result database | yes |
| R6 | `OperatorJobNode._cache_mode` (by `getattr`) | `core/nodes/operator_node.py` | An operator's cache mode | no (a public `cache_mode` exists) |
| R7 | `SpiralDBTableSource._connector()` then `connector._client` | `core/sources/spiraldb_table_source.py` | The service address an input talks to | yes |
| R8 | `SpiralDBTableSource._project_id`, `._dataset`, `._table_name` | same | Name the table in advice added to a refused read | yes |
| R9 | `SpiralDBTableSource._too_large` (replaced on the class) | same | Append advice to the "more rows than `max_rows`" error | yes |
| R10 | `SpiralDBKeyedConnector._project_id` (in a wrapper of `lookup_table`) | `databases/spiraldb_keyed/connector.py` | Report reads per project | yes |
| R11 | `SpiralDBTable._connector._project_id` (in wrappers of `scan_batches`, `arrow_schema`, `count_rows`) | same | Report reads per project | yes (as "keyed table stores") |
| R12 | `SpiralDBTables._project_id` (in wrappers of `table_paths`, `has_table`, `arrow_schema`, `recorded_schema`, `scan`) | `databases/spiraldb_keyed/tables.py` | Report reads of a writable database per project | yes |
| R13 | `ConnectorArrowDatabase._connector` then `connector._client` (by `getattr`) | `databases/connector_arrow_database.py` | The service address and project of a database | yes |
| R14 | module function `_list_dataset(client, project_id, dataset)` | `databases/spiraldb_keyed/connector.py` | List a dataset's tables from its catalog, reading no row | yes |
| R15 | module function `_service_call(...)` | same | Wrap that listing call in Orcapod's error translation | yes |
| R16 | module attributes `sp` and `_list_dataset` replaced | same | Serve a local copy of the data in place of the service (development and tests) | no |
| R17 | `PipelineJob._load_saved_job(stream, database=..., result_database=..., read_only=..., repository_database=...)` | `pipeline/job.py` | Load a published job from the exact text it has checked | yes |
| R18 | `PipelineJob._saved_text()` (read, then replaced on the instance) | `pipeline/job.py` | Check the document a publication will store, then make the repository publish exactly that text | no |
| R19 | `PipelineRepository._saved_publication(name, ver)` | `pipeline/repository.py` | Read a publication's saved job text to check it before loading | no (ITL-2260 added the record, not the text) |
| R20 | `PipelineRepository._database` (by `getattr`) | `pipeline/repository.py` | Check the repository's database is the expected one | no |
| R21 | `PipelineJob._retry_attachment_flushes` (by `getattr`) | `pipeline/job.py` | The databases whose failed flushes the next run retries | no |
| R22 | `orcapod.pipeline.node_run.write_scope_databases` | `pipeline/node_run.py` (not exported) | Every database a full run writes | no |
| R23 | `orcapod.core.pod_result_databases.pod_result_databases` | `core/pod_result_databases.py` (not exported) | The result databases a function node's own pods write | no |

The library's tests also replace `ConnectorArrowDatabase._connector._client` and a source's
connector client to point at another address; that is test scaffolding and gets no
accessor. `PipelineJob._database` (read in tests) is covered by ITL-2260's
`PipelineJob.database`.

The needs, grouped (most valuable first, as in the issue):

- **N1. Where a node, cache or job writes.** R1, R4, R5, R6, R21, R22, R23.
- **N2. What a wrapper wraps.** R2, R3.
- **N3. Where a SpiralDB source or database lives** (project, dataset, table, service
  address). R7, R8, R10, R13.
- **N4. Annotate a refused SpiralDB read.** R9 (with R8).
- **N5. Load or publish exactly a checked document.** R17, R18, R19, R20.
- **N6. Connector internals.** R11, R12, R14, R15, R16.

## 2. Needs to accessors

**New** marks a decided member; **existing** one that already serves. Every new accessor is
read-only. Amended to the decisions of 2026-12-15.

| Need | Private name | Public replacement | Kind | Status |
|---|---|---|---|---|
| N2 | `CachedSource._source` | `CachedSource.cached_source` | property | existing (documented) |
| N1 | `CachedSource._cache_database` | `CachedSource.cache_database -> ArrowDatabaseProtocol` | property | **new** |
| N2 | `DerivedSource._origin` | `DerivedSource.origin -> FunctionJobNode \| OperatorJobNode \| RootSource` | property | **new** |
| N1 | `FunctionJobNode._pipeline_database` | `FunctionJobNode.pipeline_database -> ArrowDatabaseProtocol \| None` | property | **new** |
| N1 | `OperatorJobNode._pipeline_database` | `OperatorJobNode.cache_database -> ArrowDatabaseProtocol \| None` | property | **new** |
| N1 | `SideEffectJobNode._pipeline_database` | none (decision 9) | | not exposed |
| N1 | `FunctionJobNode._cached_function_pod.result_database` | `FunctionJobNode.result_database -> ArrowDatabaseProtocol \| None` | property | **new** |
| N1 | (ephemeral result database) | `FunctionJobNode.ephemeral_result_database` | property | **changed** to read-only (Q6) |
| N1 | `OperatorJobNode._cache_mode` | `OperatorJobNode.cache_mode` | property | existing (documented) |
| N1 | `write_scope_databases`, `pod_result_databases`, `PipelineJob._retry_attachment_flushes` | none: dropped (decision 10, ITL-2321) | | not exposed |
| N3 | `SpiralDBTableSource._project_id` | `SpiralDBTableSource.project_id -> str` | property | **new** |
| N3 | `SpiralDBTableSource._dataset`, `._table_name` | `SpiralDBTableSource.table_identifier -> str` (opaque display text) | property | **new** |
| N3 | `SpiralDBTableSource._connector()._client` | `SpiralDBTableSource.service_address() -> str` (normalized) | method | **new** |
| N3 | `SpiralDBKeyedConnector._project_id` | `SpiralDBKeyedConnector.project_id -> str` | property | **new** |
| N3 | `connector._client` (address) | `SpiralDBKeyedConnector.service_address()` | method | existing, **changed** to return the normalized address (Q9) |
| N3 | `ConnectorArrowDatabase._connector` | `ConnectorArrowDatabase.connector -> DBConnectorProtocol` | property | **new** |
| N4 | `SpiralDBTableSource._too_large` | `SpiralDBReadTooLargeError.source -> SpiralDBTableSource` (the caller catches and adds a note) | exception attribute | **new** (Q3) |
| N5 | `PipelineRepository._database` | `PipelineRepository.database -> ArrowDatabaseProtocol` | property | **new** |
| N5 | `PipelineRepository._saved_publication`, `PipelineJob._load_saved_job` | `PipelineRepository.load(..., validator=)` | new keyword | **new** (Q1) |
| N5 | `PipelineJob._saved_text` | `PipelineJob.to_json() -> str` | method | **new** |
| N5 | replacing `job._saved_text` to publish a checked text | `PipelineRepository.publish(..., validator=)` | new keyword | **new** (Q2) |
| N6 | `_list_dataset`, `_service_call` | `SpiralDBKeyedConnector.get_table_names()` reads only the catalog; `check_schema_table()` checks the schema table | changed behaviour, new method | **changed** (Q5) |
| N6 | `SpiralDBTable._connector`, `SpiralDBTables._project_id` | none: internal classes (section 4, Q7, ITL-2320) | | not exposed |
| N6 | `connector._client`, module `sp` | none (see section 4) | | not exposed |

Count: 13 new members (properties, methods and the error attribute), two new keywords, one
new method changing where a check runs, three changed behaviours, three new error classes,
and three existing members that already serve.

## 3. Per class: existing and proposed interface

### 3.1 `CachedSource` (`orcapod.core.sources.CachedSource`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `HASH_COLUMN_NAME` | attribute | `= _record_hash` | no | (no docstring) |
| `REPORTS_WHAT_IT_READS` | attribute | `= False` | no | (no docstring) |
| `SOURCE_KIND` | attribute | `= cached` | no | (no docstring) |
| `SOURCE_VERSION` | attribute | `= 1` | no | (no docstring) |
| `TABLE_IS_ROWS` | attribute | `= True` | no | (no docstring) |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Delegate to the underlying stream's as_table. |
| `cache_path` | property | `-> tuple[str, ...]` | yes | Cache table path ending in the layout version. |
| `cached_source` | property | `-> SourceProtocol` | yes | The source this cache reads and keeps the rows of. |
| `check_for_new_data` | method | `() -> bool` | yes | Check the wrapped source; move only if the next read shows new rows (ITL-1102). |
| `check_saved_config` | classmethod | `(config: dict[str, Any]) -> None` | yes | Refuse unsupported saved cache configurations on job load. |
| `clear_cache` | method | `() -> None` | yes | Discard in-memory cached stream (forces rebuild on next access). |
| `config_for_resave` | classmethod | `(config: dict[str, Any]) -> dict[str, Any]` | yes | Apply the save policies of the retained source and cache database. |
| `content_hash` | method | `(hasher: SemanticHasherProtocol \| None = None) -> ContentHash` | yes | Reuse a polling delegate's preimage digest during a chain read. |
| `from_config` | classmethod | `(config: dict[str, Any], db_registry: DatabaseRegistryProtocol \| None = None) -> CachedSource` | yes | Reconstruct a CachedSource from a config dict. |
| `get_all_records` | method | `(columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table \| None` | yes | Retrieve the cached records that the current Arrow hasher wrote. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the first rows without presenting or writing a row of the cache. |
| `identity_structure` | method | `() -> Any` | yes | Identity from the ``source_id``, the Arrow schema and the key columns. |
| `is_stale` | property | `-> bool` | yes | True if the wrapped source has been modified since the last build. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | yes | Delegate to the underlying stream's iter_data. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | yes | Delegate to the underlying stream's keys. |
| `last_modified` | property | `-> datetime \| None` | yes | When the cached view or its binding last changed. |
| `live_source_inputs` | property | `-> tuple[StreamProtocol, ...]` | yes | A cache can read its wrapped source live. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | yes | Delegate to the underlying stream's output_schema. |
| `require_storable_cache` | method | `() -> None` | yes | Refuse a cache database that cannot store this source's cache table. |
| `snapshot_batch_streams` | method | `() -> Iterator[StreamProtocol] \| None` | yes | ``None``: a ``CachedSource`` has no per-batch snapshot read of its own, so a job's async route reads it whole (ITL-1347, stage 5a). It answers for itself, never by asking what it wraps. |
| `source_id` | property | `-> str` | yes | The wrapped source's source id: the cache presents that source's rows. |
| `source_name` | property | `-> str` | yes | The name part of the wrapped source's source id. |
| `to_config` | method | `(db_registry: DatabaseRegistryProtocol \| None = None) -> dict[str, Any]` | yes | Serialize this CachedSource configuration to a JSON-compatible dict. |

Inherited from `RootSource`: see 3.4.

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `cache_database` | read-only property | `ArrowDatabaseProtocol` | The database the cache table is kept in, as given to `cached(cache_database=...)` or the constructor; `cache_path` is the table's path in it. | Never absent: a `CachedSource` always has one. |

`cached_source` already serves R2 (it is documented; it returns the wrapped source).

### 3.2 `DerivedSource` (`orcapod.core.sources.DerivedSource`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `PROVISIONAL` | attribute | `= True` | no | (no docstring) |
| `REPORTS_WHAT_IT_READS` | attribute | `= False` | no | (no docstring) |
| `SOURCE_KIND` | attribute | `= derived` | no | (no docstring) |
| `SOURCE_VERSION` | attribute | `= 1` | no | (no docstring) |
| `TABLE_IS_ROWS` | attribute | `= True` | no | (no docstring) |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Delegate to the underlying stream's as_table. |
| `check_for_new_data` | method | `() -> bool` | yes | Take in the origin's rows if they changed since this source read them. |
| `check_saved_config` | classmethod | `(config: dict[str, Any]) -> None` | yes | Validate saved tag-copy names and locators before resolving the origin. |
| `config_for_resave` | classmethod | `(config: dict[str, Any]) -> dict[str, Any]` | yes | Apply the save policy of the retained origin. |
| `content_hash` | method | `(hasher: SemanticHasherProtocol \| None = None) -> ContentHash` | yes | Resolve the stored-result identity afresh after its origin is rebound. |
| `default_slot_name` | property | `-> str \| None` | yes | Name an implicit slot after its result node unless given a source ID. |
| `from_config` | classmethod | `(config: dict[str, Any], db_registry: Any = None) -> DerivedSource` | yes | Rebuild a derived source by first rebuilding its origin. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the first rows of the origin's records, without computing. |
| `identity_structure` | method | `() -> Any` | yes | Return what the content hash is built from. |
| `iter_data` | method | `()` | yes | Delegate to the underlying stream's iter_data. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | yes | Delegate to the underlying stream's keys. |
| `last_modified` | property | `-> datetime \| None` | yes | When this source's rows or its origin's binding last changed. |
| `live_source_inputs` | property | `-> tuple[StreamProtocol, ...] \| None` | yes | Expose live origins while treating stored-result job nodes as leaves. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | yes | Delegate to the underlying stream's output_schema. |
| `require_saved_source_id` | classmethod | `(config: Mapping[str, Any]) -> None` | yes | Validate saved names in ``tags_as_data`` configs (ITL-1313). |
| `restored_result_origin` | property | `-> FunctionJobNode \| OperatorJobNode \| None` | yes | Expose a reopened reader's physical storage to slot binding validation. |
| `run` | method | `() -> StreamView` | yes | Read the derived source through the stream run interface, when supported. |
| `snapshot_batch_streams` | method | `() -> Iterator[StreamProtocol] \| None` | yes | ``None``: a ``DerivedSource`` has no per-batch snapshot read of its own, so a job's async route reads it whole (ITL-1347, stage 5a). It answers for itself, never by asking what it wraps. |
| `source_name` | property | `-> str` | yes | Resolve an automatic name against the current stored-result identity. |
| `stored_binding_dependencies` | property | `-> tuple[StoredBindingDependency, ...]` | yes | Return saved slot dependencies that the detached reader cannot walk. |
| `stored_result_origin` | property | `-> FunctionJobNode \| OperatorJobNode \| None` | yes | Return the stored-result node for the slot dependency walk. |
| `to_config` | method | `(db_registry: Any = None) -> dict[str, Any]` | yes | Serialize this source to a JSON-compatible dict. |

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `origin` | read-only property | `FunctionJobNode \| OperatorJobNode \| RootSource` | What this source derives from: the job node whose stored results it reads, or the root source whose tags it offers as data (`tags_as_data`). The object given at construction (`node.as_source()` gives the node), or rebuilt on load; after a load, a job-node origin is the node reopened from storage, not the writer's live node. | Never absent. |

`stored_result_origin` exists but answers a narrower question (the stored-result node for the
slot dependency walk, `None` for a root-source origin), so it does not serve R3, which walks
into a root origin. `origin` is the general accessor; see Q8 on keeping both.

### 3.3 `SpiralDBTableSource` (`orcapod.sources.SpiralDBTableSource`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `DISPLAY_PARTS` | attribute | `= (_dataset, _project_id)` | no | (no docstring) |
| `PROJECTS_COLUMNS` | attribute | `= True` | no | (no docstring) |
| `SOURCE_KIND` | attribute | `= spiraldb_table` | no | (no docstring) |
| `SOURCE_VERSION` | attribute | `= 1` | no | (no docstring) |
| `TABLE_IS_ROWS` | attribute | `= True` | no | (no docstring) |
| `TAKES_TAG_ONLY_COLUMNS` | attribute | `= True` | no | (no docstring) |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Scan the table and return its rows as one PyArrow table (all held in memory). |
| `async_iter_data` | method | `() -> AsyncIterator[tuple[TagProtocol, DataProtocol]]` | yes | Yield the table's ``(tag, data)`` pairs, reading each batch off the event loop. |
| `check_for_new_data` | method | `() -> bool` | yes | Advance the pinned version when the table has a newer one (ITL-1102). |
| `close` | method | `() -> None` | yes | Release this source's reference to the SDK client after its reads finish. |
| `condition` | property | `-> Condition` | yes | The row conditions this source reads under (``where`` and ``where=`` combined), applied by SpiralDB in the scan: the empty ``Condition`` when it reads every row. Part of no identity (``_restriction_identity``). |
| `create` | classmethod | `(project_id: str, table_name: str, *, schema: pa.Schema \| None = None, primary_key: Sequence[str], rows: pa.Table, dataset: str = default, config: OrcapodConfig \| None = None, overrides: dict[str, str] \| None = None) -> SpiralDBTableSource` | yes | Create a keyed table with its first rows and open it as a source. |
| `from_config` | classmethod | `(config: dict[str, Any], db_registry=None) -> SpiralDBTableSource` | yes | Reconstruct a SpiralDBTableSource from a config dict, reading no rows. |
| `has_newer_version` | method | `() -> bool` | yes | Return whether the table has a version newer than ``pinned_version``. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the source's first ``n`` rows, read in one bounded scan. |
| `identity_structure` | method | `() -> Any` | yes | Identity from the source id (``spiraldb_table_v1:`` and the table's locator), the schema and the key columns (the primary key, or ``record_id_columns``), as for every root source; no class name (ITL-1425). |
| `insert` | method | `(rows: pa.Table) -> int` | yes | Insert Arrow rows, skipping exact retries and refusing changed keys. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | yes | Scan the table and yield its ``(tag, data)`` pairs, one batch held at a time. |
| `pinned_snapshot` | method | `() -> SpiralDBTableSource` | yes | A copy of this source that reads its pinned version (``_copy``). |
| `pinned_version` | property | `-> int \| None` | yes | The table version every read of this source scans (no round trip). |
| `projected_batch_streams` | method | `(data_columns: Collection[str]) -> Iterator[ArrowTableStream] \| None` | yes | Scan only the columns needed for ``data_columns``, in batches (ITL-1798). |
| `projected_table` | method | `(data_columns: Collection[str], *, columns: ColumnConfig \| dict[str, Any] \| None = None) -> pa.Table \| None` | yes | Scan only the columns needed for ``data_columns`` (ITL-1776). |
| `restricted_to_keys` | method | `(columns: Sequence[str], rows: Collection[tuple[object, ...]]) -> SpiralDBTableSource \| None` | yes | A copy reading only the rows whose ``columns`` hold one of ``rows`` (ITL-2256). |
| `restriction_defines_source` | property | `-> bool` | yes | Whether the restriction given when this source was built (``where=``, ``limit=``) defines it, so that publishing a job keeps it (ITL-2255). |
| `row_count_estimate` | property | `-> int` | yes | The whole table's row count, exact: every key is read to count it. |
| `row_limit` | property | `-> int \| None` | yes | The most rows this source reads (``limit=``), or ``None`` for no limit. Part of no identity (``_restriction_identity``). |
| `run` | method | `() -> StreamView` | yes | Read the whole table into memory and return a ``StreamView`` of every row. |
| `snapshot_batch_streams` | method | `() -> Iterator[ArrowTableStream]` | yes | The table's rows as ``async_iter_data`` reads them: streams of at most ``batch_rows`` rows, the pinned version scanned once, one SpiralDB batch held at a time, read as they are asked for (ITL-1347, stage 5a). |
| `strip_run_restrictions` | staticmethod | `(config: dict[str, object]) -> dict[str, object]` | yes | Restore the defining predicate and limit, or their unrestricted defaults. |
| `table_id` | property | `-> str` | yes | SpiralDB's own id of the table this source reads. |
| `to_config` | method | `(db_registry=None) -> dict[str, Any]` | yes | Serialize source configuration to a JSON-compatible dict. |
| `where` | method | `(/, *conditions: Mapping[str, object] \| Condition \| ColumnRef \| None, **columns: object) -> SpiralDBTableSource` | yes | Return a new source on the same table that reads only the matching rows. |

`to_config()` already returns `project_id`, `dataset` and `table_name`, but as a saved form, not
an accessor.

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `project_id` | read-only property | `str` | The SpiralDB project the table is in, as given. | Never absent. |
| `table_identifier` | read-only property | `str` | SpiralDB's own full name of the table, `<project>.<dataset>.<table>`: opaque display text that callers never parse. | Never absent. |
| `service_address()` | method | `str` | The normalized address of the SpiralDB service this source reads, as `SpiralDBKeyedConnector.service_address()` gives it. A method, not a property: it may open the source's connector (and so need a sign-in). | Raises `RuntimeError` when the source is closed; raises `SpiralDBSignInError` when no sign-in is available. |

No `dataset` and no `table_name` (decision 3): the split into three parts depends on the
connector and the table format.

### 3.4 `RootSource` (`orcapod.core.sources.RootSource`, in the API reference): shared base of the three sources

Existing (no change proposed):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `DISPLAY_PARTS` | attribute | `= (, )` | no | (no docstring) |
| `PROJECTS_COLUMNS` | attribute | `= False` | no | (no docstring) |
| `PROVISIONAL` | attribute | `= False` | no | (no docstring) |
| `REPORTS_WHAT_IT_READS` | attribute | `= True` | no | (no docstring) |
| `TABLE_IS_ROWS` | attribute | `= False` | no | (no docstring) |
| `TAKES_TAG_ONLY_COLUMNS` | attribute | `= False` | no | (no docstring) |
| `arrow_schemas` | property | `-> tuple[pa.Schema, pa.Schema]` | yes | The Arrow schemas of this source's tag and data columns (ITL-640). |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Delegate to the underlying stream's as_table. |
| `cached` | method | `(cache_database: ArrowDatabaseProtocol, cache_path_prefix: tuple[str, ...] = (), **kwargs: Any) -> CachedSource` | yes | Return a ``CachedSource`` wrapping this source. |
| `check_for_new_data` | method | `() -> bool` | yes | Check whether the data behind the source changed; if so, take it in. |
| `condition` | property | `-> Condition` | yes | The row conditions this source reads under (ITL-1218). |
| `content_hash` | method | `(hasher: SemanticHasherProtocol \| None = None) -> ContentHash` | yes | Return the content hash, recording a provisional source's use (ITL-1314). |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the first ``n`` rows of the table the source holds, without computing. |
| `identity_structure` | method | `() -> Any` | yes | Identity from the ``source_id``, the Arrow schema and the key columns. |
| `iter_data` | method | `()` | yes | Delegate to the underlying stream's iter_data. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | yes | Delegate to the underlying stream's keys. |
| `kind_part` | classmethod | `() -> str` | yes | The kind part of this class's source ids: ``<SOURCE_KIND>_v<SOURCE_VERSION>``. |
| `live_source_inputs` | property | `-> tuple[StreamProtocol, ...] \| None` | yes | Identify the inputs read live through this source. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | yes | Delegate to the underlying stream's output_schema. |
| `pinned_snapshot` | method | `() -> SourceProtocol \| None` | yes | A source that reads this source's current version, or ``None``. |
| `pipeline_hash` | method | `(hasher: SemanticHasherProtocol \| None = None) -> ContentHash` | yes | Return the pipeline hash, recording a provisional source's use (ITL-1314). |
| `pipeline_identity_structure` | method | `() -> Any` | yes | Return the hashes of the Arrow tag and data schemas: the pipeline identity. |
| `producer` | property | `-> None` | yes | Root sources have no upstream source pod. |
| `projected_batch_streams` | method | `(data_columns: Collection[str]) -> Iterator[StreamProtocol] \| None` | yes | This source's rows in batches, read with only ``data_columns``, or ``None``. |
| `projected_table` | method | `(data_columns: Collection[str], *, columns: ColumnConfig \| dict[str, Any] \| None = None) -> pa.Table \| None` | yes | Read only the columns needed for ``data_columns``, when this kind can. |
| `require_saved_name_fields` | classmethod | `(config: dict[str, Any]) -> None` | yes | Check reserved settings in a saved source config. |
| `restricted_to_keys` | method | `(columns: Sequence[str], rows: Collection[tuple[object, ...]]) -> SourceProtocol \| None` | yes | A source reading only the rows whose ``columns`` hold one of ``rows``. |
| `row_limit` | property | `-> int \| None` | yes | The most rows this source reads (ITL-1218): ``None``, no limit, unless its kind can be limited (``SpiralDBTableSource(limit=...)``). |
| `saved_source_name` | classmethod | `(config: dict[str, Any]) -> str \| None` | yes | Return the name a saved source config holds, warning on a version change. |
| `snapshot_batch_streams` | method | `() -> Iterator[StreamProtocol] \| None` | yes | This source's whole rows as streams of record batches, or ``None``. |
| `source_id` | property | `-> str` | yes | The source id, ``<kind>_v<N>:<name>``: in the registry, system tags and tokens. |
| `source_name` | property | `-> str` | yes | The source's name: the given ``source_id``, or the default (ITL-1425). |
| `strip_run_restrictions` | staticmethod | `(config: dict[str, object]) -> dict[str, object]` | yes | Return the saved config for publication without its run restrictions. |
| `upstreams` | property | `-> tuple[StreamProtocol, ...]` | yes | Sources have no upstream dependencies. |

### 3.5 `SpiralDBKeyedConnector` (`orcapod.databases.SpiralDBKeyedConnector`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `close` | method | `() -> None` | yes | Close this connector and release its SDK client. Idempotent. |
| `create_table_if_not_exists` | method | `(table_name: str, columns: list[ColumnInfo], pk_column: str) -> None` | yes | Refuse to create a table: this connector writes nothing directly. |
| `delete_table` | method | `(table_name: str) -> None` | yes | Refuse to drop a table: this connector writes nothing directly. |
| `existing_record_ids` | method | `(table_name: str, id_column: str, ids: set[bytes]) -> set[bytes]` | yes | Refuse a duplicate check for writes, which SpiralDB does not support. |
| `from_config` | classmethod | `(config: dict[str, Any]) -> SpiralDBKeyedConnector` | yes | Reconstruct a SpiralDBKeyedConnector from a config dict. |
| `get_arrow_schema` | method | `(table_name: str) -> pa.Schema` | yes | Return the schema of the batches ``scan_batches`` yields, without scanning. |
| `get_column_info` | method | `(table_name: str) -> list[ColumnInfo]` | yes | Return column metadata with Arrow types. |
| `get_pk_columns` | method | `(table_name: str) -> list[str]` | yes | Return primary-key column names in declaration order. |
| `get_publisher_identity` | method | `() -> str \| None` | yes | Return the type and stable ID of the SDK's authenticated caller. |
| `get_row_count_estimate` | method | `(table_name: str, asof: int \| None = None) -> int` | yes | Return the table's row count, exact, by reading every key. |
| `get_spiral_table_id` | method | `(table_name: str) -> str` | yes | Return SpiralDB's own id of the table (for example ``table_example12345``). |
| `get_table_names` | method | `() -> list[str]` | yes | Return all table names in this connector's dataset, sorted alphabetically. |
| `get_table_version` | method | `(table_name: str) -> int` | yes | Return the table's current version, usable as ``asof`` in ``scan_batches``. |
| `iter_batches` | method | `(query: str, params: Any = None, batch_size: int = 1000) -> Iterator[pa.RecordBatch]` | yes | Execute a full-table scan and yield results as Arrow RecordBatches. |
| `keeps_field_metadata` | property | `-> bool` | yes | Whether this connector keeps Arrow field metadata: it does, in the dataset's schema table (ITL-1186); schema evolution is refused by ``ConnectorArrowDatabase``. |
| `lookup_table` | method | `(table_name: str) -> SpiralDBTable` | yes | Look the table up once, for several items of its metadata (ITL-1350). |
| `scan_batches` | method | `(table_name: str, *, where: Condition \| None = None, limit: int \| None = None, asof: int \| None = None) -> Iterator[pa.RecordBatch]` | yes | Scan a table, optionally restricted, and yield prepared Arrow batches. |
| `service_address` | method | `() -> str` | yes | Return the address (API URL) of the SpiralDB service this connector reads. |
| `share_client` | method | `() -> SpiralDBKeyedConnector` | yes | Return an independently closable connector in the same SDK client scope. |
| `to_config` | method | `() -> dict[str, Any]` | yes | Serialize connection configuration to a JSON-compatible dict. |
| `unstorable_column_reason` | method | `(name: str, arrow_type: pa.DataType, *, primary_key: bool) -> str \| None` | yes | Refuse every column: a plain connector writes nothing. A job whose database is on a plain connector is refused when the database is attached, before it runs (a writable SpiralDB database checks its columns itself). |
| `unstorable_table_name_reason` | method | `(table_name: str) -> str \| None` | yes | Say why SpiralDB cannot hold a table of this name: it holds every name. |
| `upsert_records` | method | `(table_name: str, records: pa.Table, id_column: str, skip_existing: bool = False) -> None` | yes | Refuse to write rows: this connector writes nothing directly. |
| `validate_records` | method | `(records: pa.Table) -> None` | yes | Refuse the rows: a plain connector writes nothing. Called before a database on a plain connector buffers them. |
| `write_lock` | property | `-> WriteLock` | yes | The ``WriteLock`` a write scope of this connector's dataset acquires before its first write (``NoWriteLock`` unless one was given). |

`to_config()` already returns `project_id` and `dataset` as a saved form.

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `project_id` | read-only property | `str` | The SpiralDB project this connector reads (and, when writable, writes). | Never absent. Readable after `close()` (it is configuration, not a connection). |
| `service_address()` | existing method, changed | `str` | Returns the normalized address (Q9). | Raises `RuntimeError` when closed. |
| `get_table_names()` | existing method, changed | `list[str]` | Lists the dataset's tables from SpiralDB's catalog only, reading no table (not the schema table); the schema table's name is still left out; a writable connector is still refused. See Q5. | |
| `check_schema_table()` | new method | `None` | Checks the dataset's schema table against SpiralDB's listing: `TableSchemaError` when it is incomplete, a warning (once) about tables it records that the dataset no longer holds. Orcapod never calls it itself; see the implementation notes. | Refuses a closed or writable connector. |

No `dataset` property (decision 5).

### 3.6 `SpiralDBTable` (`orcapod.databases.spiraldb_keyed.connector.SpiralDBTable`, not in the API reference)

Returned by the public `SpiralDBKeyedConnector.lookup_table`. Existing (no change proposed; see
section 4 and Q7):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `arrow_schema` | method | `(asof: int \| None = None, *, reuse_snapshot_of: SpiralDBTable \| None = None) -> pa.Schema` | no | The schema of the batches ``scan_batches`` yields (``get_arrow_schema``). |
| `count_rows` | method | `(*, asof: int \| None = None, at_most: int \| None = None) -> int` | no | Count rows using a projection of one key column. |
| `key_columns` | property | `-> list[str]` | no | The primary-key column names in declaration order (no round trip). |
| `row_count_estimate` | method | `(asof: int \| None = None) -> int` | no | Return the table's row count, exact, by reading every key (``count_rows``). |
| `scan_batches` | method | `(*, where: Condition \| None = None, limit: int \| None = None, asof: int \| None = None, columns: Sequence[str] \| None = None, max_scan_bytes: int \| None = None) -> Iterator[pa.RecordBatch]` | no | Yield prepared Arrow batches from this resolved table in key order. |
| `table_id` | property | `-> str` | no | SpiralDB's own id of the table (no round trip). |
| `version` | method | `() -> int` | no | The table's version at the lookup (``get_table_version``). |
| `version_at` | method | `(asof: int \| None) -> int` | no | The version a read with ``asof`` reads: the newest not after it (``None``: the version at the lookup), as SpiralDB resolves it. |
| `with_connector` | method | `(connector: SpiralDBKeyedConnector) -> SpiralDBTable` | no | Return this table read through ``connector``, which shares its SDK client. |

### 3.7 `SpiralDBTables` (`orcapod.databases.spiraldb_keyed.tables.SpiralDBTables`, not in the API reference): the keyed table store

Internal: only `ConnectorArrowDatabase` reaches it, through the connector. Existing (no change
proposed; see section 4 and Q7):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `acquire_write_lock` | method | `() -> None` | no | Acquire the scope's write lock before an invocation. |
| `arrow_schema` | method | `(table_name: str) -> pa.Schema` | no | The schema rows of the table are read with: logical types live, field and schema metadata as recorded. |
| `attach_run` | method | `(state: RunState) -> None` | no | Write these tables in a scope (``spiraldb_keyed.write_scope``). |
| `column_info` | method | `(table_name: str) -> list[ColumnInfo]` | no | The table's columns, as ``arrow_schema`` gives them. |
| `data_context` | method | `(records: pa.Table) -> str` | no | Return the one data context of rows to store (``_one_data_context``). |
| `detach_run` | method | `(state: RunState) -> None` | no | Leave the scope ``attach_run`` was given ``state`` for. |
| `existing_record_ids` | method | `(table_name: str, ids: Collection[bytes]) -> set[bytes]` | no | Return the ids among ``ids`` the table at ``table_name`` holds. |
| `has_table` | method | `(table_name: str) -> bool` | no | Whether the database table at a computed name holds rows (and a manifest). |
| `holds_record_id` | method | `(table_name: str, record_id: bytes) -> bool \| None` | no | Whether the table at ``table_name`` holds a committed row of ``record_id``, as the scope's key index has it; ``None`` outside a scope. |
| `key_column` | attribute | `= __record_id` | no | (no docstring) |
| `operation` | method | `() -> Iterator[None]` | no | One public operation of ``ConnectorArrowDatabase`` (an add, a flush, a read): each table is opened and judged once inside it, and that snapshot reused for reads. A write opens a fresh snapshot. Operations nest and the snapshots are forgotten when the outermost ends. Code the database does not control runs ``outside_operation``. |
| `outside_operation` | method | `() -> Iterator[None]` | no | Give a caller's callback its own operation and discard previous snapshots. |
| `recorded_data_context` | method | `(table_name: str) -> str \| None` | no | Return the recorded data context of a table with committed rows. |
| `recorded_schema` | method | `(table_name: str) -> pa.Schema` | no | The logical schema the table's manifest records, exactly as recorded: a logical type in its storage form with the identifier bytes it was written with. |
| `scan` | method | `(table_name: str, *, columns: Collection[str] \| None = None) -> Iterator[pa.RecordBatch]` | no | Read and decode every row, optionally projecting stored columns. |
| `table_name` | method | `(path: tuple[str, ...]) -> str` | no | Return the table name of a full record path, and remember the path. |
| `table_paths` | method | `(prefix: tuple[str, ...], pending: Collection[tuple[str, ...]]) -> list[tuple[str, ...]]` | no | Return the full paths of the database tables under ``prefix``, and of the pending ones. |
| `unstorable_column_reason` | method | `(name: str, arrow_type: pa.DataType, primary_key: bool) -> str \| None` | no | Why the codec cannot keep a column. |
| `validate` | method | `(records: pa.Table, table_name: str \| None) -> None` | no | Check rows to buffer: their one data context, the one the table at ``table_name`` records when it holds rows, and the codec on the last row of each key, as kept. |
| `write` | method | `(table_name: str, records: pa.Table, *, on_append_error: Callable[[], None] \| None = None) -> None` | no | Write rows whose keys the table does not hold yet; the first write creates the table and records its identity and manifest. The run keeps an index of the keys already stored and the keys appended during the run. Concurrent writes through different handles in one scope use the same index. |
| `write_scope` | method | `(*, invocation: bool = False) -> Iterator[None]` | no | Use the current run scope or open one for this write call. |

### 3.8 `ConnectorArrowDatabase` (`orcapod.databases.ConnectorArrowDatabase`, in the API reference)

`SpiralDatabase(project_id, dataset, ...)` is a function that returns one of these over a
`SpiralDBKeyedConnector`, so it is the database class a caller gets back for SpiralDB. Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `RECORD_ID_COLUMN` | attribute | `= __record_id` | no | (no docstring) |
| `add_record` | method | `(record_path: tuple[str, ...], record_id: str \| bytes, record: pa.Table, skip_duplicates: bool = False, flush: bool = False) -> None` | yes | Add a single record identified by ``record_id``. |
| `add_records` | method | `(record_path: tuple[str, ...], records: pa.Table, record_id_column: str \| None = None, skip_duplicates: bool = False, flush: bool = False) -> None` | yes | Add multiple records to the pending batch. |
| `at` | method | `(*path_components: str) -> ConnectorArrowDatabase` | yes | Return a new ConnectorArrowDatabase scoped to the given sub-path. |
| `base_path` | property | `-> tuple[str, ...]` | yes | The current relative root of this database view (always () for root instances). |
| `config_for_resave` | classmethod | `(config: dict[str, Any]) -> dict[str, Any]` | yes | Apply the save policy of the retained connector. |
| `fail_pending_result` | method | `(record_path: tuple[str, ...]) -> None` | yes | Withdraw records depending on this table's current commit attempt. |
| `flush` | method | `() -> None` | yes | Insert all ready batches into the connector. |
| `flush_batch` | method | `(record_path: tuple[str, ...]) -> None` | yes | Commit one table's ready records. |
| `flush_batch_in_order` | method | `(record_path: tuple[str, ...]) -> None` | yes | Commit ready pipeline records, retrying a failed append in row order. |
| `flush_result_batch` | method | `(record_path: tuple[str, ...], *, publish_records: bool) -> None` | yes | Commit a durable result table even if no pipeline records are stored. |
| `flush_result_batch_in_order` | method | `(record_path: tuple[str, ...], *, publish_records: bool) -> None` | yes | Commit a result table's ready records, retrying a failed SpiralDB append one row at a time, in order, up to the first row that fails. |
| `from_config` | classmethod | `(config: dict[str, Any]) -> ConnectorArrowDatabase` | yes | Refuse: a connector is not rebuilt from a saved configuration (ITL-1391). |
| `get_all_records` | method | `(record_path: tuple[str, ...], record_id_column: str \| None = None) -> pa.Table \| None` | no | (no docstring) |
| `get_committed_records` | method | `(record_path: tuple[str, ...], record_id_column: str \| None = None) -> pa.Table \| None` | yes | Return committed records without reading the pending batch. |
| `get_publisher_identity` | method | `() -> str \| None` | yes | Return the connector's authenticated identity when it exposes one. |
| `get_record_by_id` | method | `(record_path: tuple[str, ...], record_id: str \| bytes, record_id_column: str \| None = None, flush: bool = False, *, committed_only: bool = False) -> pa.Table \| None` | no | (no docstring) |
| `get_records_by_ids` | method | `(record_path: tuple[str, ...], record_ids: Collection[str \| bytes], record_id_column: str \| None = None, flush: bool = False) -> pa.Table \| None` | no | (no docstring) |
| `get_records_with_column_value` | method | `(record_path: tuple[str, ...], column_values: Collection[tuple[str, Any]] \| Mapping[str, Any], record_id_column: str \| None = None, flush: bool = False, *, columns: Collection[str] \| None = None, committed_only: bool = False) -> pa.Table \| None` | no | (no docstring) |
| `get_table_schema` | method | `(record_path: tuple[str, ...]) -> pa.Schema \| None` | yes | Read the committed or queued schema without fetching rows. |
| `guard_record` | method | `(record_path: tuple[str, ...], record_id: bytes, dependency: PendingCommit) -> AbstractContextManager[None]` | yes | Prevent this record's publication until its result commits. |
| `guard_table_schema` | method | `(record_path: tuple[str, ...], check: Callable[[pa.Schema], None]) -> AbstractContextManager[None]` | yes | Check the schema at the connector's commit. |
| `keeps_field_metadata` | property | `-> bool` | yes | Whether this database keeps Arrow field metadata: as its connector states. |
| `list_exact_table_paths` | method | `(prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]` | yes | List the original paths from the connector's table catalog. |
| `list_table_paths` | method | `(prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]` | yes | List the paths of the tables stored under ``prefix``. |
| `pending_result` | method | `(record_path: tuple[str, ...], record_id: bytes) -> PendingCommit \| None` | yes | Return a commit dependency for a buffered result, or verify it is stored. |
| `refresh_table` | method | `(record_path: tuple[str, ...]) -> None` | yes | Nothing to refresh: every read queries the connector's backend (ITL-1408). |
| `require_storable` | method | `(schema: pa.Schema) -> None` | yes | Refuse a table schema with a column the connector cannot store (ITL-1162). |
| `require_storable_path` | method | `(record_path: tuple[str, ...]) -> None` | yes | Refuse a record path whose full depth exceeds this database's limit. |
| `spiral_acquire_write_lock` | method | `() -> None` | yes | Acquire the active write scope's lock for this writable SpiralDB database. |
| `spiral_completion_lookup` | method | `(record_path: tuple[str, ...]) -> Callable[[bytes], bool] \| None` | yes | Create a completion lookup for one execution of a side-effect node. |
| `spiral_records_match_context` | method | `(record_path: tuple[str, ...], current: str) -> bool` | yes | Whether a writable SpiralDB path has no rows of another data context. |
| `spiral_writable` | property | `-> bool` | yes | Whether this database uses writable SpiralDB scopes. |
| `spiral_write_scope` | method | `() -> AbstractContextManager[None]` | yes | Use this writable database's run scope or open a direct one. |
| `stores_records` | attribute | `= True` | no | (no docstring) |
| `table_exists` | method | `(record_path: tuple[str, ...]) -> bool` | yes | Return ``True`` if a table exists at ``record_path``. |
| `to_config` | method | `(db_registry: Any = None) -> dict[str, Any]` | yes | Serialize configuration to a JSON-compatible dict. |
| `validate_records` | method | `(records: pa.Table) -> None` | yes | Raise ``ValueError`` if the connector could not store ``records`` as given. |

Public instance attribute set in `__init__`: `max_hierarchy_depth` (the deepest record path
it accepts). Four reading methods (`get_all_records`, `get_record_by_id`,
`get_records_by_ids`, `get_records_with_column_value`) have no docstring, so they are public
but absent from the API reference: fixed here (decision 8), with Google docstrings.

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `connector` | read-only property | `DBConnectorProtocol` | The connector this database reads and writes through (`SpiralDBKeyedConnector`, `SQLiteConnector`, `PostgreSQLConnector`), as given. For inspection: its `project_id`, `service_address()`, `to_config()`. Writing through it directly bypasses the database's buffering and checks and is not supported (a writable SpiralDB connector refuses raw writes already). | Never absent. A view made with `at(...)` returns the same connector. |

### 3.9 Job nodes

`FunctionJobNode`, `OperatorJobNode` and `SourceJobNode` are in the API reference
(`docs/api/nodes.md`). `SideEffectJobNode` (`orcapod.side_effects`, provisional) is not.
Their shared bases (`RunHoldingNode`, `FunctionNodeBase`, `OperatorNodeBase`,
`SourceNodeBase`) are not listed, so the members defined there are public by name only; the
API reference shows `ProvenanceMethods`.

#### `FunctionJobNode`

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `add_pipeline_record` | method | `(tag: TagProtocol, input_data: DataProtocol, data_record_id: uuid.UUID, computed: bool, is_ephemeral: bool = False, output_data_hash: ContentHash \| None = None, *, run_id: str \| None = None) -> None` | yes | Add a pipeline record for a row that produced output. |
| `as_node` | method | `() -> FunctionNode` | yes | Return the lightweight ``FunctionNode`` equivalent of this job node. |
| `as_source` | method | `(tags_as_data: Mapping[str, str] \| None = None, *, source_id: str \| None = None)` | yes | Return a DerivedSource backed by the DB records of this node. |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Return the rows of this node's current run as a PyArrow table. |
| `async_execute` | method | `(input_channel: ReadableChannel[tuple[TagProtocol, DataProtocol]], output: WritableChannel[tuple[TagProtocol, DataProtocol]], *, observer: ExecutionObserverProtocol \| None = None, error_policy: Literal[continue, fail_fast] = continue, run_id: str \| None = None, load_only: bool = False) -> None` | yes | Streaming async execution for FunctionJobNode. |
| `attach_databases` | method | `(pipeline_database: ArrowDatabaseProtocol \| None = None, result_database: ArrowDatabaseProtocol \| None = None, ephemeral_database: ArrowDatabaseProtocol \| None = None) -> None` | yes | Attach databases for persistent caching and pipeline records. |
| `clear_cache` | method | `() -> None` | yes | Clear in-memory output caches, content hash cache, and node identity path cache. |
| `compute_instance_id` | method | `(tag: TagProtocol, input_data: DataProtocol) -> bytes` | yes | Compute the instance id of a (tag, data) pair, the id a row is looked up by. |
| `execute` | method | `(input_stream: StreamProtocol, *, observer: ExecutionObserverProtocol \| None = None, error_policy: Literal[continue, fail_fast] = continue, run_id: str \| None = None, load_only: bool = False) -> StreamProtocol` | yes | Execute all data from a stream: compute, persist, and cache. |
| `execute_data` | method | `(tag: TagProtocol, data: DataProtocol) -> tuple[TagProtocol, DataProtocol \| None]` | yes | Execute a single data: compute, persist, and cache. |
| `from_descriptor` | classmethod | `(descriptor: dict[str, Any], input_stream: StreamProtocol \| None = None, databases: dict[str, Any] \| None = None, job_content_hash: str \| None = None, expected_row_count: int \| None = None, *, stored_tables: StoredFunctionTables \| None = None, function_pod: FunctionPodProtocol \| None = None, job_node_hash: str \| None = None) -> FunctionJobNode` | yes | Restore a function job node and its saved run's database metadata. |
| `get_all_records` | method | `(columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table \| None` | yes | Public table view: return all computed results joined with their pipeline records. |
| `get_cached_results` | method | `(instance_ids: list[bytes], *, load_only: bool = False) -> dict[bytes, tuple[TagProtocol, DataProtocol]]` | yes | Public cache façade: return already-computed results for the given instance ids. |
| `has_missing_stored_results` | method | `(rows: Iterable[tuple[TagProtocol, DataProtocol]]) -> bool` | yes | Check the inputs of a read-only node against its stored entries. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the first rows of the node's current run; never runs the function. |
| `held_instance_ids` | method | `() -> list[bytes]` | yes | The instance id of each row this node holds, in the order it holds them. |
| `held_row_count` | method | `() -> int` | yes | The number of rows ``iter_data`` yields now, counted from the run's inputs. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | yes | Yield the (tag, data) rows of this node's current run. |
| `last_run_not_stored` | property | `-> int` | yes | Inputs the node's last completed run skipped because nothing was stored. |
| `require_storable_tables` | method | `(pipeline_database: ArrowDatabaseProtocol, result_database: ArrowDatabaseProtocol \| None = None) -> None` | yes | Refuse databases that cannot store this node's tables (ITL-1162). |
| `run` | method | `(*, load_only: bool = False) -> StreamView` | yes | Run the node as a job run would, and return a ``StreamView`` of its rows. |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | yes | Assign or remove the ephemeral result database. |
| `unavailable_function` | property | `-> str` | yes | Name this node and the saved callable whose code is unavailable. |

Public instance attribute set in `__init__`: `ephemeral_result_database:
ArrowDatabaseProtocol | None`, the database that holds this node's ephemeral results for the
session (`None` when none); it is assigned through `set_ephemeral_database`. See Q6.

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `pipeline_database` | read-only property | `ArrowDatabaseProtocol \| None` | The database this node writes its pipeline records to (`attach_databases(pipeline_database=...)`; in a job, the view `job.database.at(*job.name)`). | `None` until databases are attached. |
| `result_database` | read-only property | `ArrowDatabaseProtocol \| None` | The database this node stores its function results in: the `result_database` given to `attach_databases` (in a job, the job's separate result database when it has one), by default `pipeline_database.at("_result")`. Not the ephemeral database, and not a result database the pod itself carries (`@function_pod(result_database=...)`). | `None` until databases are attached. |
| `ephemeral_result_database` | instance attribute made a read-only property (Q6) | `ArrowDatabaseProtocol \| None` | Set only through `set_ephemeral_database`. | `None` when none is set. |

#### `OperatorJobNode`

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `as_node` | method | `() -> OperatorNode` | yes | Return the lightweight ``OperatorNode`` equivalent of this job node. |
| `as_source` | method | `(tags_as_data: Mapping[str, str] \| None = None, *, source_id: str \| None = None)` | yes | Return a DerivedSource backed by the DB records of this node. |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Return the output of the node's current run as a PyArrow table. |
| `async_execute` | method | `(inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]], output: WritableChannel[tuple[TagProtocol, DataProtocol]], *, observer: ExecutionObserverProtocol \| None = None, load_only: bool = False) -> None` | yes | Async execution with cache mode handling when DB is attached. |
| `async_execute_batches` | method | `(inputs: Sequence[RecordBatchInput], output: RecordBatchOutput, *, observer: ExecutionObserverProtocol \| None = None, load_only: bool = False) -> None` | yes | Run the node over input channels of Arrow record batches (ITL-1347, stage 5a). |
| `attach_databases` | method | `(pipeline_database: ArrowDatabaseProtocol, cache_mode: CacheMode = <CacheMode.OFF: off>) -> None` | yes | Attach a database for persistent caching and pipeline records. |
| `cache_mode` | property | `-> CacheMode` | yes | How the node caches its output (``OFF``, ``LOG`` or ``REPLAY``): set by ``attach_databases``, ``CacheMode.OFF`` until then. |
| `clear_cache` | method | `() -> None` | yes | Clear output caches and node identity path cache. |
| `declared_data_tags` | method | `() -> tuple[str, ...]` | yes | Return the data-tags of this node's output, as the node declares them. |
| `execute` | method | `(*input_streams: StreamProtocol, observer: ExecutionObserverProtocol \| None = None, load_only: bool = False) -> StreamProtocol` | yes | Execute input streams: compute, persist, and cache. |
| `from_descriptor` | classmethod | `(descriptor: dict[str, Any], operator: OperatorPodProtocol \| None, input_streams: tuple[StreamProtocol, ...] \| list[StreamProtocol], databases: dict[str, Any], job_content_hash: str \| None = None, expected_row_count: int \| None = None, *, restore_cache_path: bool = False, fresh_run: bool = False, excluded_from_publication: bool = False, job_node_hash: str \| None = None) -> OperatorJobNode` | yes | Construct an OperatorJobNode from a serialized descriptor. |
| `get_all_records` | method | `(columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table \| None` | yes | Retrieve all stored records from the pipeline database. |
| `get_cached_output` | method | `() -> StreamProtocol \| None` | yes | Read the stored view in REPLAY mode, without holding a run's output. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the first rows of the node's current run; never runs the operator. |
| `held_row_count` | method | `() -> int` | yes | The number of rows of the node's current run, from its output table. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | yes | Return an iterator over the (tag, data) rows of the node's current run. |
| `require_storable_tables` | method | `(pipeline_database: ArrowDatabaseProtocol, cache_mode: CacheMode = <CacheMode.OFF: off>) -> None` | yes | Refuse a database that cannot store this node's cache (ITL-1162). |
| `run` | method | `(*, load_only: bool = False) -> StreamView` | yes | Run the node as a job run would, and return a ``StreamView`` of its rows. |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | yes | No-op — full ephemeral support for operators is deferred to ITL-509. |

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `cache_database` | read-only property | `ArrowDatabaseProtocol \| None` | The database this node keeps its output cache in (written only when `cache_mode` is `LOG` or `REPLAY`; in a job, the view `job.database.at(*job.name)`). Named for what it holds, not `pipeline_database` (decision 9). | `None` until databases are attached. |

`cache_mode` already serves R6.

#### `SideEffectJobNode` (provisional, not in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `async_execute` | method | `(inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]], output: WritableChannel[tuple[TagProtocol, DataProtocol]], *, observer: ExecutionObserverProtocol \| None = None, run_id: str \| None = None, load_only: bool = False) -> None` | no | Async side-effect delivery with semaphore-bounded concurrency. |
| `attach_databases` | method | `(pipeline_database: ArrowDatabaseProtocol \| None = None) -> None` | no | Attach or detach the pipeline database. |
| `clear_cache` | method | `() -> None` | no | Drop the rows the last run passed on: the node is stale and reads empty. |
| `execute` | method | `(input_stream: StreamProtocol, *, observer: ExecutionObserverProtocol \| None = None, run_id: str \| None = None, load_only: bool = False) -> StreamProtocol` | no | Execute side-effect delivery for all rows in ``input_stream``. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | no | Return the first rows the last run passed on; never delivers. |
| `held_row_count` | method | `() -> int` | no | The number of rows the last run of this node passed on (``iter_data``'s count). |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | no | Yield the rows the last run of this node passed on; never delivers. |
| `require_storable_tables` | method | `(pipeline_database: ArrowDatabaseProtocol) -> None` | no | Refuse a database that cannot store this node's invocation log (ITL-1162). |
| `run` | method | `(*, load_only: bool = False) -> StreamView` | no | Run the node as ``job.run()`` runs it and return a ``StreamView`` of its rows. |

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| (none) | | | Decision 9: nothing is exposed on `SideEffectJobNode`. | |

#### `SourceJobNode`

Existing (no change proposed: a source slot writes no database; its bound source is
`bound_source`, and a cache is reached through `CachedSource.cache_database`):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `arrow_schema` | method | `() -> pa.Schema` | yes | The Arrow schema of the columns this stream passes between job nodes. |
| `arrow_types_declared` | property | `-> bool` | yes | False for a narrower bind (see ``arrow_schema``), else as every source node. |
| `as_node` | method | `() -> SourceNode` | yes | Return the lightweight ``SourceNode`` equivalent of this job node. |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | yes | Materialize the concrete source as a PyArrow Table. |
| `async_iter_data` | method | `() -> AsyncIterator[tuple[TagProtocol, DataProtocol]]` | yes | Delegate to ``bound_source.async_iter_data()`` when bound. |
| `binding_generation` | property | `-> int` | yes | In-memory revision of this slot's binding, independent of identity. |
| `bound_source` | property | `-> StreamProtocol \| None` | yes | The concrete stream currently bound to this slot, or ``None``. |
| `execute_restricted_to_keys` | method | `(columns: Sequence[str], rows: Collection[tuple[object, ...]], *, observer: ExecutionObserverProtocol \| None = None) -> tuple[StreamProtocol, StreamProtocol] \| None` | yes | Read this node's source restricted to the key tuples ``rows`` (ITL-2256). |
| `from_stream` | classmethod | `(stream: StreamProtocol, name: str \| None = None) -> SourceJobNode` | yes | Create a ``SourceJobNode`` from *stream* using three-way logic. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | yes | Return the bound source's head, or no rows when no source is bound. |
| `identity_structure` | method | `() -> Any` | yes | Use the bound source's equality preimage, or the declaration's if unbound. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | yes | Delegate to concrete source, or raise if unbound. |
| `last_modified` | property | `-> datetime \| None` | yes | When the slot's content last changed: its binding or its bound source. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | yes | Return ``(tag_schema, data_schema)``, delegating to ``bound_source`` when set. |
| `region_snapshot_batches` | method | `() -> Iterator[StreamProtocol] \| None` | yes | The bound source's snapshot batch streams, asked when a job's async run decides this node's route (ITL-1347, stage 5a), or ``None``. |
| `restricted_batches` | method | `(columns: Sequence[str], rows: Collection[tuple[object, ...]]) -> tuple[Iterator[StreamProtocol], WholeRead] \| None` | yes | This node's source restricted to the key tuples ``rows``, in batches, and the node's whole read (ITL-2256); ``None``: read whole. |
| `run` | method | `(*, load_only: bool = False) -> StreamView` | yes | Read the bound source's rows and return a ``StreamView`` of all of them. |

#### Shared bases (no change proposed)

`RunHoldingNode` (function, operator and side-effect job nodes):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `held_row_count` | method | `() -> int` | no | The number of rows ``iter_data`` yields now, counted without building them. |
| `holds_current_run` | method | `(*, load_only: bool = False) -> bool` | no | Whether the node holds the rows of a run that ``run()`` would not redo. |
| `is_stale` | property | `-> bool` | no | Whether the rows this node holds are out of date, or it holds none. |
| `job_name` | attribute | `= None` | no | (no docstring) |
| `last_run` | property | `-> Any` | no | The ``RunSummary`` of this node's last ``run()``, or ``None``. |

`FunctionNodeBase`:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `arrow_schemas` | property | `-> tuple[pa.Schema, pa.Schema] \| None` | no | Return a loaded node's saved Arrow pair when both schemas can be restored. |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | no | (no docstring) |
| `clear_cache` | method | `() -> None` | no | Clear the node identity path cache. |
| `content_hash` | method | `(hasher=None) -> ContentHash` | no | Return the live identity, or the saved run's when it cannot be rebuilt. |
| `data_context` | property | `-> contexts.DataContext` | no | (no docstring) |
| `data_context_key` | property | `-> str` | no | Key of the node's data context. |
| `declared_data_tags` | method | `() -> tuple[str, ...]` | no | Return the data-tags this node lets fall through, as it declares them. |
| `ephemeral` | property | `-> bool` | no | Whether this node's new results are held for the session only (ITL-2184). |
| `executor` | property | `-> DataFunctionExecutorProtocol \| None` | no | The executor set on the underlying data function. |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | no | Return no rows: a node of this kind holds no data. See ``StreamBase.head``. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | no | (no docstring) |
| `load_status` | property | `-> Any` | no | Return the load status of this node. |
| `node_identity_path` | property | `-> tuple[str, ...]` | no | Return the node identity path for observer contextualization. |
| `node_name_path` | property | `-> tuple[str, ...]` | no | The beginning of ``node_identity_path`` up to the function's name. |
| `node_type` | property | `-> str` | no | Return ``"side_effect_function"`` when the pod injects ``InvocationContext``, else ``"function"``. |
| `node_uri` | property | `-> tuple[str, ...]` | no | Canonical URI tuple identifying this computation. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | no | Return output schema, using stored value in read-only mode. |
| `pipeline_hash` | method | `(hasher=None) -> ContentHash` | no | Return the pipeline hash, using stored value in read-only mode. |
| `producer` | property | `-> FunctionPodProtocol` | no | (no docstring) |
| `require_storable_results` | method | `(result_database: ArrowDatabaseProtocol) -> None` | no | Refuse a result database that cannot store this node's result table (ITL-1162). |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | no | Assign or remove the ephemeral result database for this node. |
| `upstreams` | property | `-> tuple[StreamProtocol, ...]` | no | (no docstring) |

`OperatorNodeBase`:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `HASH_COLUMN_NAME` | attribute | `= _record_hash` | no | (no docstring) |
| `arrow_schemas` | property | `-> tuple[pa.Schema, pa.Schema] \| None` | no | A read-only loaded node's tag and data Arrow schemas, as saved (ITL-640). |
| `cache_mode` | property | `-> CacheMode` | no | How the node caches its output: ``CacheMode.OFF`` for a node outside a job, which keeps no cache. |
| `clear_cache` | method | `() -> None` | no | Clear the node identity path cache. |
| `content_hash` | method | `(hasher=None) -> ContentHash` | no | Return the live identity, or the saved run's when it cannot be rebuilt. |
| `data_context` | property | `-> contexts.DataContext` | no | (no docstring) |
| `data_context_key` | property | `-> str` | no | Key of the node's data context. |
| `identity_structure` | method | `() -> Any` | no | Return a structure that represents the identity of this object. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | no | (no docstring) |
| `load_status` | property | `-> Any` | no | Return the load status of this node. |
| `node_identity_path` | property | `-> tuple[str, ...]` | no | Return the node identity path for observer contextualization. |
| `node_type` | attribute | `= operator` | no | (no docstring) |
| `node_uri` | property | `-> tuple[str, ...]` | no | Canonical URI tuple identifying this computation. |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | no | Return output schema, using stored value in read-only mode. |
| `pipeline_hash` | method | `(hasher=None) -> ContentHash` | no | Return the pipeline hash; a node rebuilt from a descriptor returns the saved one. |
| `pipeline_identity_structure` | method | `() -> Any` | no | Return a structure representing this element's pipeline identity. |
| `producer` | property | `-> OperatorPodProtocol` | no | (no docstring) |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | no | Assign or remove the ephemeral result database for this node. |
| `upstreams` | property | `-> tuple[StreamProtocol, ...]` | no | (no docstring) |

`SourceNodeBase`:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `arrow_schema` | method | `() -> pa.Schema` | no | The Arrow schema of the columns this stream passes between job nodes. |
| `arrow_schemas` | property | `-> tuple[pa.Schema, pa.Schema]` | no | The Arrow tag and data schemas of the slot's columns (ITL-640). |
| `arrow_types_declared` | property | `-> bool` | no | Whether ``arrow_schema()`` holds the rows' own Arrow types (ITL-1089, ITL-1347). |
| `as_table` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> pa.Table` | no | Materialize stream as a PyArrow Table. |
| `async_execute` | method | `(output: WritableChannel[tuple[TagProtocol, DataProtocol]], *, observer: ExecutionObserverProtocol \| None = None, read_columns: Collection[str] \| None = None, key_restriction: tuple[Sequence[str], Collection[tuple[object, ...]]] \| None = None) -> StreamProtocol \| None` | no | Push all (tag, data) pairs to the output channel. |
| `async_execute_batches` | method | `(output: RecordBatchOutput, *, observer: ExecutionObserverProtocol \| None = None, read_columns: Collection[str] \| None = None, keep_whole: bool = True, snapshot_streams: Iterator[StreamProtocol] \| None = None) -> StreamProtocol \| None` | no | Send this node's rows into ``output`` as Arrow record batches, as they are read (ITL-1347, stage 5a). |
| `async_iter_data` | method | `()` | no | Asynchronous iterator over (tag, data) pairs. |
| `batch_description` | method | `(read_columns: Collection[str] \| None = None) -> StreamProtocol` | no | The stream that describes the record batches this node sends in a job. |
| `computed_label` | method | `() -> str \| None` | no | Resolve the node label to the slot name. |
| `content_hash` | method | `(hasher=None) -> ContentHash` | no | Return the identity of the declared schema with the slot's live binding. |
| `data_schema` | property | `-> Schema` | no | Data schema for this input slot (resolved first, ``_resolve``). |
| `execute` | method | `(*, observer: ExecutionObserverProtocol \| None = None, read_columns: Collection[str] \| None = None) -> StreamProtocol` | no | Execute this source node: read its source once and return its output stream. |
| `explain` | method | `() -> Explanation` | no | Say what the source bound here applies itself (``StreamBase.explain``). |
| `head` | method | `(n: int = 10, *, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> StreamView` | no | Return no rows: an input slot holds no data until a source is bound. |
| `identity_structure` | method | `() -> Any` | no | Return the content identity: ``("source_node", name, schema identity)``. |
| `iter_data` | method | `() -> Iterator[tuple[TagProtocol, DataProtocol]]` | no | Yield ``(tag, data)`` pairs, or raise if data is unavailable. |
| `keys` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[tuple[str, ...], tuple[str, ...]]` | no | Return ``(tag_keys, data_keys)``. |
| `name` | property | `-> str` | no | The input-slot name used as the key in ``PipelineJob.bind(sources={...})``. |
| `node_type` | attribute | `= source` | no | (no docstring) |
| `node_uri` | property | `-> tuple[str, ...]` | no | Canonical URI tuple for this source node. |
| `open_channel` | method | `() -> RecordBatchInput` | no | Open an input channel on this node's rows, for async computation (ITL-1347). |
| `output_schema` | method | `(*, columns: ColumnConfig \| dict[str, Any] \| None = None, all_info: bool = False) -> tuple[Schema, Schema]` | no | Return ``(tag_schema, data_schema)``. |
| `pipeline_hash` | method | `(hasher=None) -> ContentHash` | no | Return the pipeline hash; a slot rebuilt from a saved job returns the saved one. |
| `pipeline_identity_structure` | method | `() -> Any` | no | Return the pipeline identity: the slot's Arrow schema identity (name-independent). |
| `producer` | property | `-> None` | no | Source nodes have no producer pod — they are root nodes. |
| `restricted_batches` | method | `(columns: Sequence[str], rows: Collection[tuple[object, ...]]) -> tuple[Iterator[StreamProtocol], WholeRead] \| None` | no | This node's rows restricted to the key tuples ``rows`` of ``columns``, in batches, and its whole read (ITL-2256), or ``None``: read whole. |
| `run` | method | `() -> StreamView` | no | Read the bound source's rows and return a ``StreamView`` of all of them. |
| `saved_type_texts` | method | `() -> dict[str, Any]` | no | The slot's column types as a saved file holds them: the one writer. |
| `tag_schema` | property | `-> Schema` | no | Tag schema for this input slot (resolved first, ``_resolve``). |
| `upstreams` | property | `-> tuple[StreamProtocol, ...]` | no | Source nodes have no upstream streams — they are root nodes. |
| `validate` | method | `(source: StreamProtocol) -> None` | no | Check that *source* fits this slot's declared schema. |

`ProvenanceMethods`:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `trace` | method | `(row: Mapping[str, Any], column: str) -> Trace` | yes | Trace cells of this node back to the source cells they were made from. |
| `why_missing` | method | `(source: str, record_id: str) -> Absence` | yes | Say whether rows from one source record reach this node, and if not, why. |

The accessors are on the concrete classes only, with no shared protocol and no base-class
member (decision 9): the stores differ in nature.

`CachedFunctionPod` (what R5 reaches through) is not exported and stays internal:
`FunctionJobNode.result_database` replaces the walk.

### 3.10 `PipelineJob` (`orcapod.pipeline.PipelineJob`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `add_from_template` | method | `(repo: PipelineRepository \| str \| Path, template_name: str \| tuple[str, ...] \| None = None, *, ver: int \| None = None) -> dict[str, str]` | yes | Add a pipeline job template to this job from a repository or saved job file. |
| `as_pipeline` | method | `() -> Pipeline` | yes | Return the lightweight ``Pipeline`` blueprint for this job. |
| `bind` | method | `(sources: dict[str, cp.StreamProtocol] \| None = None, database: ArrowDatabaseProtocol \| None = None, execution_context: ExecutionContext \| None = None, *, result_database: ArrowDatabaseProtocol \| None \| _Unchanged = <_Unchanged.UNCHANGED: unchanged>) -> None` | yes | Update bindings in place. Returns ``None``. |
| `compile` | method | `() -> None` | yes | Compile recorded invocations into a frozen DAG of job nodes. |
| `compiled_pipeline` | property | `-> Pipeline` | yes | The lightweight ``Pipeline`` blueprint for this job (lazy cache). |
| `database` | property | `-> ArrowDatabaseProtocol \| None` | yes | The database the job writes its nodes' records to, read-only. |
| `ephemeral_database` | property | `-> ArrowDatabaseProtocol \| None` | yes | The database that holds ephemeral function results for this session. |
| `execution_context` | property | `-> ExecutionContext \| None` | yes | The execution configuration, or ``None`` if unset. |
| `from_pipeline` | classmethod | `(pipeline: Pipeline, database: ArrowDatabaseProtocol \| None = None, sources: dict[str, cp.StreamProtocol] \| None = None, execution_context: ExecutionContext \| None = None, *, result_database: ArrowDatabaseProtocol \| None = None) -> PipelineJob` | yes | Create a runnable ``PipelineJob`` from a compiled ``Pipeline``. |
| `function_node_class` | attribute | `= <class orcapod.core.nodes.function_node` | no | (no docstring) |
| `is_complete` | method | `() -> bool` | yes | Return ``True`` when all source nodes are bound and a database is set. |
| `is_runnable` | method | `(node_label: str) -> bool` | yes | Return whether *node_label* and its upstreams can compute with current bindings. |
| `last_run` | property | `-> RunSummary \| None` | yes | The summary of the last run this job completed, or ``None`` before one. |
| `load` | classmethod | `(path: str \| Path, database: ArrowDatabaseProtocol \| None = None, *, result_database: ArrowDatabaseProtocol \| None = None, read_only: bool = False) -> PipelineJob \| SourceOnlyPipelineJob` | yes | Restore a ``PipelineJob`` from a JSON file. |
| `operator_node_class` | attribute | `= <class orcapod.core.nodes.operator_node` | no | (no docstring) |
| `pipeline` | property | `-> Pipeline` | yes | The compiled pure Pipeline (SourceNode-only leaves). |
| `publication` | property | `-> PipelinePublication \| None` | yes | The record of the publication this job came from, read-only. |
| `result_database` | property | `-> ArrowDatabaseProtocol \| None` | yes | The separate database for function results, read-only. |
| `run` | method | `(orchestrator: SyncPipelineOrchestrator \| AsyncPipelineOrchestrator \| None = None, observer: ExecutionObserverProtocol \| None = None, materialize_results: bool = True, commit_every_rows: int = 100, *, load_only: bool = False) -> RunSummary` | yes | Execute the resolvable subgraph of this job in place. |
| `run_async` | method | `(orchestrator: AsyncPipelineOrchestrator \| None = None, observer: ExecutionObserverProtocol \| None = None, materialize_results: bool = True, commit_every_rows: int = 100, *, load_only: bool = False) -> RunSummary` | yes | Execute the job with the async orchestrator, from async code. |
| `save` | method | `(path: str \| Path) -> None` | yes | Serialize this job to a JSON file. |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | yes | Replace the database that holds ephemeral function results. |
| `side_effect_node_class` | attribute | `= <class orcapod.side_effects.SideEffectJ` | no | (no docstring) |
| `source_node_class` | attribute | `= <class orcapod.core.nodes.source_node.S` | no | (no docstring) |
| `sources` | property | `-> dict[str, cp.StreamProtocol]` | yes | Mapping of SourceNode name to bound concrete source. |
| `to_invocations` | method | `()` | yes | Extract an ``InvocationGraph`` from the schema-based blueprint. |
| `unbound_sources` | property | `-> list[str]` | yes | Names of source slots not yet bound in this job. |

Inherited from `AbstractPipelineBase` (not in the API reference):

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `compile` | method | `() -> None` | no | Compile recorded invocations into a frozen DAG. |
| `dag` | property | `-> OrcaDAG[NodeT]` | no | Node-object DAG for this pipeline. |
| `diagram` | method | `(*, direction: Literal[LR, TB] = LR, collapse: bool = False, max_nodes: int = 400, highlight: Highlight \| None = None) -> PipelineDiagram` | no | A diagram of the DAG, drawn in a notebook without Graphviz. |
| `from_invocations` | classmethod | `(graph: InvocationGraph, name: str \| tuple[str, ...] = pipeline) -> AbstractPipelineBase` | no | Reconstruct a Pipeline or PipelineJob from an ``InvocationGraph``. |
| `function_node_class` | property | `-> type` | no | Node class to use for function-pod invocations — e.g. ``FunctionNode``. |
| `function_pods` | property | `-> dict[str, Any]` | no | Copy of compiled nodes that are function-pod nodes (label → node). |
| `name` | property | `-> tuple[str, ...]` | no | Pipeline name tuple. |
| `nodes` | property | `-> dict[str, Any]` | no | Copy of the compiled nodes dict (label → node). |
| `operator_node_class` | property | `-> type` | no | Node class to use for operator-pod invocations — e.g. ``OperatorNode``. |
| `operator_pods` | property | `-> dict[str, Any]` | no | Copy of compiled nodes that are operator-pod nodes (label → node). |
| `prepare_invocation` | method | `(invocation: PodInvocation) -> Callable[[], None]` | no | Validate *invocation* and prepare to update the topology graph. |
| `record_function_pod_invocation` | method | `(pod: cp.FunctionPodProtocol, input_stream: cp.StreamProtocol, label: str \| None = None, ephemeral: bool = False) -> None` | no | Record a function pod invocation into the graph. |
| `record_operator_pod_invocation` | method | `(pod: cp.OperatorPodProtocol, upstreams: tuple[cp.StreamProtocol, ...] = (), label: str \| None = None) -> None` | no | Record an operator pod invocation into the graph. |
| `record_side_effect_pod_invocation` | method | `(pod: cp.SideEffectPodProtocol, input_stream: cp.StreamProtocol, label: str \| None = None) -> None` | no | Record a side-effect pod invocation into the graph. |
| `records_pipeline_steps` | method | `() -> bool` | no | A job or a pipeline records steps into its graph (ITL-2184). |
| `reset` | method | `() -> None` | no | No-op — all recording state is additive and persists across with-blocks. |
| `set_ephemeral_database` | method | `(database: ArrowDatabaseProtocol \| None) -> None` | no | Assign or remove the ephemeral result database for all nodes. |
| `side_effect_node_class` | property | `-> type` | no | Node class to use for side-effect pod invocations — e.g. ``SideEffectJobNode``. |
| `source_node_class` | property | `-> type` | no | Node class to use for source (leaf) nodes — e.g. ``SourceNode``. |
| `source_pods` | property | `-> dict[str, Any]` | no | Copy of compiled nodes that are source nodes (label → node). |
| `to_invocations` | method | `() -> InvocationGraph` | no | Extract an ``InvocationGraph`` from the compiled ``_persistent_node_map``. |

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `to_json()` | method | `str` | The job as the JSON document `save(path)` writes, exactly. | Raises `RuntimeError` as `save` does when an operation that changes the job was interrupted. |

Dropped (decision 10): `written_databases()` and `pending_flush_databases`. The destination
policy is the caller's, and "everything a run writes" is not a defined property; ITL-2321
designs a write-destination policy. `saved_text()` was renamed `to_json()` (decision 11).

### 3.11 `PipelineRepository` (`orcapod.pipeline.PipelineRepository`, in the API reference)

Existing:

| Member | Kind | Signature | API ref | Meaning |
|---|---|---|---|---|
| `list_pipelines` | method | `(*, prefix: str \| tuple[str, ...] = ()) -> list[PipelinePublication]` | yes | Return latest publications matching a name-component prefix, sorted by name. |
| `list_versions` | method | `(name: str \| tuple[str, ...]) -> list[PipelinePublication]` | yes | Return publications for the name, sorted by version, or an empty list. |
| `load` | method | `(name: str \| tuple[str, ...], ver: int \| None = None, *, read_only: bool = False, database: ArrowDatabaseProtocol \| None = None, result_database: ArrowDatabaseProtocol \| None = None) -> PipelineJob \| SourceOnlyPipelineJob` | yes | Load a published job with the same rules as `PipelineJob.load`. |
| `publication` | method | `(name: str \| tuple[str, ...], ver: int \| None = None) -> PipelinePublication` | yes | Return the record of one publication. |
| `publish` | method | `(job: PipelineJob, name: str \| tuple[str, ...] \| None = None, author: str \| None = None, description: str \| None = None, *, keep_restrictions: bool = False) -> PipelinePublication` | yes | Publish a saved snapshot and return its publication. |

Decided (2026-12-15):

| Member | Kind | Type | Meaning | When absent |
|---|---|---|---|---|
| `database` | read-only property | `ArrowDatabaseProtocol` | The database the repository keeps its publications in, as given. | Never absent. |
| `publish(..., validator=None)` | new keyword | `Callable[[str], object] \| None` | Orcapod builds the JSON document it will store (run restrictions stripped, or kept with `keep_restrictions=True`), calls `validator(document)`, then stores exactly that document. A raise publishes nothing and propagates unchanged; the return value is ignored. See the implementation notes for the repeated and retried publish. | `None`: no check. |
| `load(..., validator=None)` | new keyword | `Callable[[str], object] \| None` | Orcapod reads the publication's stored JSON document, calls `validator(document)` before rebuilding any source or database, then loads exactly that document; a raise rebuilds nothing. The job keeps its `publication` record; full and `read_only=True` loads alike. | `None`: no check. |

Dropped (decision 12): `saved_job_text`, `load_text`, `publish(saved_text=)` and an
`expected_json` keyword.

## 4. Internals not to expose

| Internal | Why not | Narrower public operation |
|---|---|---|
| `SpiralDBKeyedConnector._client` (the SDK client) | Handing out the SDK object exposes its lifetime (the connector closes it, shares it across `share_client()` copies, and refuses use from a forked process) and ties callers to spiral-sdk's API. The only use is reading the service address. | `SpiralDBKeyedConnector.service_address()` (existing) and the new `SpiralDBTableSource.service_address()`. |
| `ConnectorArrowDatabase._connector._client` | Same. | `ConnectorArrowDatabase.connector.service_address()`. |
| `SpiralDBTableSource._connector()` | It creates the connector on first call and the source owns and closes it; returning it invites use after `close()`. | `project_id`, `table_identifier`, `service_address()`. |
| `SpiralDBTableSource._too_large` | It is a message builder; replacing it on the class changes every source in the process. The repository's rule is that the caller with the context annotates the error. | `SpiralDBReadTooLargeError.source` (the refused source); the caller catches it and calls `add_note(...)` with its advice. See Q3. |
| `_list_dataset`, `_service_call` (module functions) | Raw HTTP listing and Orcapod's error translation around it: implementation, and the listing goes through an endpoint spiral-sdk does not offer, so it may move. | `SpiralDBKeyedConnector.get_table_names()`, changed to read only the catalog, and `check_schema_table()` (Q5). Its errors are already translated. |
| `SpiralDBTable._connector`, `SpiralDBTables._project_id` | Both classes are internal (neither is in the API reference; `SpiralDBTables` is never handed to a caller). The downstream library reads these only inside wrappers it installs over Orcapod's methods to report reads per project; replacing Orcapod's methods is not a supported extension point, and an accessor would not make it one. | None now. The underlying need, observing reads per project, is better served by a supported read hook: ITL-2320 (Q7). |
| Module attributes `sp` and `_list_dataset` (replaced to serve a local copy) | A test and development substitution of the service. | None now. A supported way to give a connector a stand-in client is a separate design (section 6). |
| `CachedFunctionPod` | Not exported; how a node caches is internal. | `FunctionJobNode.result_database`. |

## 5. Questions and their answers (2026-12-15)

Each question as proposed, with the developer's answer.

**Q1. How to load from checked text.** The library reads a publication's text, checks it,
then loads that very text (so what it checked is what runs). Proposed: (a)
`PipelineRepository.saved_job_text(name, ver)` plus `PipelineRepository.load_text(text, ...)`;
(b) `load(..., expected_text=...)`; (c) `PipelineJob.load` taking a text stream.
**Answer: none of these.** `PipelineRepository.load(name, ver, ..., validator=None)`: Orcapod
reads the stored document, calls `validator(document)` before rebuilding any source or
database, then loads exactly that document; a raise rebuilds nothing; the job keeps its
`publication` record (decision 12).

**Q2. Publishing exactly a checked text.** Proposed: (a) a `saved_text=` keyword on
`publish`, checked against the job; (b) no public form. **Answer:**
`publish(job, ..., validator=None)`: Orcapod builds the document it will store, calls
`validator(document)`, then stores exactly that document; a raise publishes nothing and
propagates unchanged (decision 12). The validator and the store are one step, so a change to
the job after the check (a rebind) changes nothing stored.

**Q3. Annotating a refused SpiralDB read.** Proposed: (a) `SourceTooLargeError.source`;
(b) SpiralDB-specific attributes on the error; (c) a process-wide hook. **Answer:** a
SpiralDB error family beside `SpiralDBTableSource`, exported from `orcapod.sources`:
`SpiralDBReadTooLargeError(ValueError)` with a read-only `source` (always set), and its
subclasses `SpiralDBTooManyRowsError` (what `SourceTooLargeError` was) and
`SpiralDBScanTooLargeError` (moved from `orcapod.errors`, re-parented).
`SourceTooLargeError` is removed with no alias: it was SpiralDB-only, recently added and
barely used. The caller adds its advice with `add_note` (decision 13).

**Q4. Pending flush databases.** Proposed: a separate `pending_flush_databases` property
beside `written_databases`. **Answer: both dropped** (decision 10): the destination policy is
the caller's, and "everything a run writes" is not a defined property. ITL-2321 designs a
write-destination policy.

**Q5. Listing a dataset's tables without reading rows.** Proposed: (a) change
`get_table_names()` to read only the catalog and move the consistency warning to where the
schema table is read anyway; (b) a new `catalog_table_names()`. **Answer: (a)**, with the
consistency check as a new public method, `check_schema_table()`, run only where the
schema table is read anyway, never on a plain listing (decision 6). As implemented, a table
open keeps refusing an incomplete schema table and the gone-table warning comes only from
an explicit `check_schema_table()`, since it needs a listing a table open does not make (the
implementation notes; for confirmation in review).

**Q6. `FunctionJobNode.ephemeral_result_database` is a writable public attribute.**
**Answer:** made a read-only property with the same name, set only through
`set_ephemeral_database`.

**Q7. Per-project read reporting.** **Answer:** nothing exposed on `SpiralDBTable` and
`SpiralDBTables`. Read observers are ITL-2320 (general, through connector protocol methods).

**Q8. `DerivedSource.origin` beside `stored_result_origin`.** **Answer:** keep both, as they
are; ITL-2318 reconsiders `stored_result_origin` and `restored_result_origin` later.

**Q9. Normalized service addresses.** **Answer:** yes: `service_address()` returns the
normalized address, on the source and on `SpiralDBKeyedConnector`, and both docstrings say
so.

## 6. Out of scope (observed in passing)

The library also imports from modules Orcapod does not export: `databases.spiraldb_keyed.schema_table`
(`SCHEMA_TABLE`), `.identity`, `.sign_in` (`require_sign_in`, `saved_login_path`),
`.connector` (`SpiralDBTableNotFoundError`, `service_address`, `normalize_service_address`),
`databases.store_table_names`, `pipeline.serialization` (`config_without_run_restrictions`,
`NESTED_SOURCE_CONFIG_KEYS`), `core.sources.spiraldb_table_source.DEFAULT_MAX_ROWS` and
`utils.arrow_utils.normalize_to_large_types`. These are public names in internal modules, not
private attributes; deciding which belong in `orcapod.databases`, `orcapod.errors` or
`orcapod.pipeline` is a separate review (suggested follow-up issue). A supported way to give a
connector a stand-in client for local copies and tests (R16) is another.
