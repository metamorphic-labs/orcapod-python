# Writable SpiralDB table source (ITL-2061)

## Proposed public API

`SpiralDBTableSource.create(project_id, table_name, *, schema=None, primary_key, rows,
dataset="default", config=None, overrides=None)` creates a keyed table with a nonempty
initial Arrow table in an existing dataset and returns an ordinary
`SpiralDBTableSource`. The declaration defaults to `rows.schema`. When an explicit
`pyarrow.Schema` is given, the rows must conform to it. `primary_key` is a nonempty
ordered sequence of column names.
`source.insert(rows: pa.Table) -> int` returns the number of rows actually inserted.
An empty valid batch or a batch entirely of identical retries returns `0`.

```python
import pyarrow as pa

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import SpiralDBTableSource

schema = pa.schema([
    pa.field("method_id", pa.large_string(), nullable=False),
    pa.field("threshold", pa.int32(), nullable=False),
])
methods = SpiralDBTableSource.create(
    project_id, "analysis_methods", dataset=dataset,
    schema=schema, primary_key=("method_id",),
    rows=pa.Table.from_pylist(
        [{"method_id": "baseline", "threshold": 3}], schema=schema,
    ),
)
methods.insert(pa.Table.from_pylist(
    [{"method_id": "strict", "threshold": 5}], schema=schema,
))

@function_pod(output_keys="effective_threshold")
def effective_threshold(threshold: int) -> int:
    return threshold * 2

job = PipelineJob(name="method_settings", database=DeltaTableDatabase("job_store"))
with job:
    effective_threshold.pod(methods, label="effective_threshold")
job.run()  # Checks the source and advances its read snapshot before processing.
```

Subsequent sessions open the existing table with the ordinary constructor. The
created source has the existing default identity
`spiraldb_table_v1:<project>.<dataset>.<table>@<table id>`. The ordered primary key
supplies the default tags and canonical JSON record IDs. Inserting rows preserves
these IDs and the source's schema and identity, so the job can reuse results for
its existing rows. The write schema describes stored user columns. Derived data-tag
copies, provenance and system columns are added on read.

## Decision points

1. **Put writing on the source or expose a companion?**
   - **Source methods.** `create` returns the normal source and `insert` uses the
     same location, authentication and table ID. This is the shortest path from
     definition to use in a job. The method needs to guard read views (decision 4).
   - **Companion writer.** A `SpiralDBTableWriter` owns the write configuration and
     can return a source. The type makes the write intent explicit, at the cost of
     two objects and a second open API.
   - **Recommendation.** Source methods, with SpiralDB-specific write logic kept
     private. Other source kinds can make their own API decisions when needed.
     Leave the pipeline store and its writable connector mode as they are. Share
     low-level SDK helpers where their existing contracts fit.
   - **Decided** — Source methods as recommended.

2. **What happens if the name already exists?**
   - **Exclusive create.** Use the SDK's `exist_ok=False`. Any existing table
     produces the store's conflict, including one with the same schema and key.
     Users open a known existing table with the constructor.
   - **Create or open.** A repeated declaration succeeds only if the complete
     recorded Arrow schema and the ordered primary key match. A mismatch reports
     the differing column or key order. An absent or invalid schema record blocks
     adoption. This helps setup scripts retry but adds an existing-table contract
     and must handle a create race and an incompletely published declaration.
   - **Recommendation.** Exclusive create. Validate names, schema and ordered,
     non-nullable primary-key fields before making a write call. Use the source's
     reserved-name, supported-type and key rules. Preserve the original store
     error on a refused operation and include the table and operation as context.
     Let the store decide permissions.
   - **Decided** — Exclusive create as recommended.

3. **How is a full schema published for an empty table?**
   - **Persist the declaration at creation.** The keyed SDK creates only the key
     schema. The repository's fake models a zero-row append as a no-op, and the
     SDK's keyed schema change API documents column drops. Use the dataset's
     existing schema table to record the full Arrow declaration by immutable table
     ID. The reader currently requires the recorded columns to match the physical
     snapshot. Teach it to use the declaration and return typed empty results for
     the version-zero, key-only snapshot of a table provisioned this way. Match the
     physical key schema exactly in this case. Leave the normal mismatch checks in
     place for written versions, including the first nonempty append. This lets
     existing sources and pre-insert snapshots retain the same schema after the
     first write.
   - **Require initial rows at creation.** An initial nonempty append establishes
     the data columns and the existing reader can use the record as it does today.
     This reduces reader changes but prevents defining an empty parameter table.
   - **Recommendation.** Persist the declaration at creation. Verify the empty and
     first-append paths against the pinned SDK in phase 2. Arrange the declaration
     in the service's column order, with the primary-key fields in key order, and
     preserve declared metadata and nullability. Publish the new schema row and
     recalculated completion marker in one registry append, preserving existing
     rows and the registry's scope. Serialize schema-registry updates across
     writers in the same dataset. Physical creation and registry publication are
     separate operations. Preflight the registry, report any partial failure with
     the table address and ID if known, and require explicit recovery before
     retrying exclusive create. A failed create must never adopt or drop an
     existing table under the name.
   - **Decided** — Require nonempty initial rows. Validate the full initial batch
     before any write. Record the committed table's schema using the existing
     schema-table format so its declared flags and metadata survive. Keep the
     existing reader's version and schema rules. A historical `asof` before the
     seed commit still fails the schema check. Persisting a declaration for an
     empty table remains a possible later change.
   - If a complete registry already exists, publish the new record and its updated
     completion marker together. If the registry is missing, create it after the
     seed append and commit its first record and marker together. The SDK creates
     the registry separately from the commit, so reads can fail briefly during
     bootstrap. A failed first registry commit reports the new table address and ID.
     An administrator verifies which writes committed and restores the complete
     registry and the seeded table's declaration before retrying. An existing
     incomplete registry is refused during preflight.

4. **How does insert distinguish retries from conflicts?**
   - **Point lookups followed by one append.** Open the latest snapshot by the
     source's location and verify its immutable ID, recorded schema and ordered
     primary key. Validate the entire batch before writing. Group it by the full
     stored primary key, collapsing identical duplicates and refusing conflicting
     duplicates. Use the existing full-key `scan_keys` helper to fetch existing
     rows with all compared columns in one multi-range scan, or bounded batches of
     ranges for larger inputs. These point reads request only rows whose keys
     match incoming full keys. Skip identical rows, refuse the whole insert if
     any matched row differs, and send the remaining rows in one SDK append. Compare Arrow values
     without Python or Polars conversion that could lose precision. Exact typed
     content includes timestamp precision and floating-point bits, including NaN
     payloads and signed zero. Use the stored primary key and refuse `date64`
     key values with sub-day components, naming the column.
   - **Full table scan followed by append.** Easy to prototype, but every insert
     pays to read the whole table. A key-only scan plus a scan of matched values
     also grows with table size.
   - **Store-side conditional insert.** An atomic insert-if-absent or a version
     precondition would close the race across writers. The pinned SDK exposes
     upsert, and its staged writes do not expose either condition. A local lock or
     a second version check cannot protect against direct SDK or remote writers.
   - **Recommendation.** Use point lookups with one writer at a time per table,
     consistent with the keyed store's single-writer model. Serialize the entire
     lookup through append among Orcapod source writers in one process. Document
     that callers must serialize writers across processes and clients. A competing
     writer between lookup and append can otherwise be overwritten by the SDK.
     After an ambiguous append failure, a retry reopens the latest snapshot and
     compares again. It may find rows already committed.
   - **Decided** — Point lookups with the single-writer requirement as recommended.
     The conflict check scans key columns for the same prefix and calendar day
     of the first `date64` key column. It reads payload columns only for
     matching full keys. For a composite key, the prefix comprises the columns
     before that date column. Even a single-row retry may scan many keys on a
     busy day for that prefix.

5. **Which source instances may insert?**
   - **Allow ordinary unrestricted sources.** Refuse a source with a nonempty
     `where`, a `limit`, an explicit `asof`, or an internal `pinned_snapshot()`.
     The ordinary source's current read pin is compatible with writing because
     conflict checks open a separate, current handle. `max_rows` and `batch_rows`
     are read sizing controls and do not restrict writing.
   - **Allow every view to insert into the underlying table.** This avoids a
     second open when the source is restricted or historical. An insert may land
     outside the visible rows, and a historical view may never see any row it wrote.
   - **Recommendation.** Allow ordinary unrestricted sources and explain how to
     open one in the rejection message. Use the table ID guard so a stale source
     cannot write to a replacement table under the same name.
   - **Decided** — Allow ordinary unrestricted sources as recommended. Refuse
     `record_id_columns` that differ from the stored primary key. Open a source
     with the default primary-key identity to write.

6. **When does a reader see new rows?**
   - **Refresh on the existing check.** A successful insert leaves the source's
     read handle, version pin and modified time alone. The next
     `check_for_new_data()` discovers the newer version, verifies its schema,
     swaps handles and moves modified time to the time of the check. This applies
     equally to the writing source and to another existing ordinary reader. Jobs
     already perform this check before running. Users can call it before an
     interactive read. An explicitly pinned `asof` stays fixed.
   - **Refresh the writer immediately.** Provides read-your-writes for that object,
     but introduces a second refresh path and a failure mode where the insert
     commits and the subsequent metadata refresh fails. Other readers still need
     to check.
   - **Recommendation.** Keep `check_for_new_data()` as the refresh path. An
     identical retry sends no append and creates no new version or modified-time
     change. A version advance outside the insert still follows the usual rules.
   - **Decided** — Refresh through the existing check as recommended.

7. **Accept Python mappings directly or require Arrow?**
   - **Arrow only.** Callers construct `pa.Table` from Python with the explicit
     schema, as in the example. This keeps type conversion visible. Validate
     names (including duplicates, missing and extra columns), exact Arrow field
     types and nullability against the recorded declaration before appending.
     Match columns by name and reorder to the declaration. Check actual nulls in
     non-nullable fields, including nested fields, using the reader's rules.
     Report the offending column or field path. Require incoming types to match
     the declared large representation, with no cast or widening at insert.
   - **Arrow and mappings.** Convert each mapping using the table's declared Arrow
     types. This removes one call for users but requires defined rules for exact
     Python value conversion, rounding, overflow, absent fields and unexpected
     keys. `pa.Table.from_pylist` alone is insufficient for those guarantees.
   - **Recommendation.** Arrow only. Normalize the declaration to Orcapod's large
     variants at creation using the existing schema normalization rules. Keep
     widths, metadata and field nullability. Table metadata stays authoritative.
     The insert validates the Arrow table it receives. Explicit construction from
     Python is responsible for checking the original mapping keys if needed.
   - **Decided** — Require Arrow tables and keep `rows` as the parameter name so
     ITL-2062 can add support for sequences of Python mappings.

8. **Where should the example live?**
   - **Sources concepts page.** Put the parameter-table example alongside the
     SpiralDB table section, where readers already learn how to open tables,
     configure jobs and refresh sources. Mark the live example for the docs
     harness to skip because it needs a SpiralDB dataset and write access.
   - **Workshop tutorial.** More room for an end-to-end task, with an external
     service prerequisite in a tutorial otherwise built on a local dataset.
   - **Recommendation.** Add a writing subsection to `docs/concepts/sources.md`.
     Show create once, insert Python values through a typed Arrow table, open the
     table for later runs and let the job refresh it. Put the single-writer
     requirement and conflict behavior beside the insert call.
   - **Decided** — Add the example to the Sources concepts page as recommended.

## Phase 2 acceptance checks

Use the existing fake SpiralDB integration setup for repeatable coverage and
throwaway tables with cleanup for the opt-in live checks. Exercise refusal of
empty initialization and typed reading after creation, composite keys in both orders,
multiple data columns, nullable and large variants,
stable source and record IDs, repeated batches with no version advance, and mixed
new and conflicting rows with no writes. Check a same-content retry and changed
content at Arrow precision. Cover wrong names, type widths and field nullability,
including a late-invalid row, and assert that each refusal names its column and
leaves the version alone. Cover a restricted view, an explicit historical version,
and a pinned snapshot, plus two ordinary sources refreshing after one writes.
Check table replacement and an injected store permission failure. Verify that
adding one declaration to a populated registry preserves the other schema records.
