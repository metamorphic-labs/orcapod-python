# Keyed SpiralDB as a Job's Database

A job can keep everything it stores in a SpiralDB dataset: function results, pipeline
records, operator caches, cached sources and side-effect logs. Open the dataset as a
**writable SpiralDB database** and give it to the job as any other database.

!!! warning "Provisional in 0.4.0"
    The writable SpiralDB database is provisional. The format of its tables (how a table is named,
    what its metadata records, how values are encoded) and its writer lease may change in
    a later version, and a later version may not read tables written now. Nothing of the
    database enters a hash: a job's hashes, ids and stored paths are the same on SpiralDB as
    on Delta.

## Opening the SpiralDB database

Use `SpiralDatabase(project_id, dataset)` to open a writable database for a job, its
separate result database, or a cached source. Install `orcapod[spiraldb]` and sign in
through spiral-sdk before opening the database.

```python
from orcapod import PipelineJob
from orcapod.databases import SpiralDatabase


def make_job(project_id: str, dataset: str) -> PipelineJob:
    return PipelineJob(name="experiment", database=SpiralDatabase(project_id, dataset))
```

Call `make_job` with a project identifier and dataset you can write to, then bind
the steps the job will run.

<!-- docs-test: skip -->
```python
from orcapod import function_pod
from orcapod.sources import DictSource


@function_pod(output_keys="double")
def double_reading(reading: int) -> int:
    return reading * 2


readings = DictSource(
    data=[{"sample_id": "s1", "reading": 3}],
    tag_columns=["sample_id"],
    tag_only_columns=True,
    source_id="readings",
)
job = make_job("my-project-123456", "pipeline_results")
with job:
    double_reading.pod(readings, label="double")
```

Spiral-sdk signs in using the `SPIRAL_*` environment variables or a saved `spiral login`.
`SpiralDatabase` currently returns a `ConnectorArrowDatabase` backed by
`SpiralDBKeyedConnector`. It defaults to `writable=True` and passes options such as
`overrides` to the connector. Use `writable=False` to open the plain keyed layout.
The default backend may change in a later release.
Orcapod will announce any change one release ahead. Build the database with the explicit
connector to choose the keyed backend directly.

Each stored table is one keyed table of the dataset, named from its path (a readable
part of the path and a digest of all of it). Its metadata records the full path, the
layout, the data context and the columns, so a table under that name that another
writer made for something else is refused, never written over. The database reads
and writes only the tables it made: it does not take over a table it did not write.

## One writer at a time

The SpiralDB database has one writer at a time. Every run of a job (`job.run()`, `job.run_async()`,
a job node's `run()`, and a load-only run that reads a cached source) takes the
dataset's **writer lease** before it checks a source, computes or writes anything, and
releases it when it ends, also when it fails. A run whose database and result database
are on one dataset takes one lease.

While one run holds the lease, a second writer, in this process or another, is refused
when its run starts, with `LeaseBusyError`. Nothing of its run has happened then: no
source was checked, nothing computed, no data table made. (A run that writes
several datasets takes their leases one after another, so a dataset whose lease it took
before the refusal may hold a new lease table, released.) The error names the lease's table
id and who holds it. The lease is refuse-only: the second writer does not wait and never
takes the lease over, and a lease does not expire.

Run the job with the step bound above and handle a lease refusal at the call site.

<!-- docs-test: skip -->
```python
from orcapod.databases.spiraldb_lease import LeaseBusyError

try:
    job.run()
except LeaseBusyError as refused:
    print(refused)
    # SpiralDB dataset 'pipeline_results' has a conflicting writer lease (owner ..., table ID ...). ...
```

Only a job run writes the SpiralDB database, through the writable connectors it holds the
lease with (those of its databases and of the cached sources it reads). A write through
any other writable connector (a cached source read outside a run, a `ConnectorArrowDatabase` over a
connector of its own or over a `share_client()` copy, flushed directly) raises `SpiralDBLeaseRequiredError` before
anything is written, also while a run holds the dataset's lease. A write through a
running job's own databases from outside the run (another thread, an observer) is not
told apart from the run's own: do not write through them while the job runs. A
load-only run of a job writes no node's table, so it takes a lease only for a cached
source it reads. A run takes one lease per dataset of one service: writable connectors
whose client reaches the same service share it, whether their address was left to the
default or given (`overrides={"server.url": ...}`).

The run checks for stored keys using an index shared by its writable connectors.
Every write any of them commits, from any thread, updates it, and so does the run's
listing of the dataset's tables: a side-effect receipt or a table written during the
run is seen at once by every later lookup of the run. After an append whose outcome
is unknown (a lost reply), the index is read again from the table as it is then.
Every writer must respect the dataset's lease. Writes from outside the lease can
invalidate the index and are unsupported.

A function job node's `run()` can commit every 100 rows and at the end of the node.
Batching requires an attached pipeline database and a pod that takes no invocation
context. The node must commit only to writable SpiralDB databases or
`InMemoryArrowDatabase` instances, including at least one writable SpiralDB database.
Other node runs commit after each row. This includes a standalone function node
with only an ephemeral result database and a node writing to a store such as Delta
or PostgreSQL, where another reader can see each result as it is stored. A
context-taking function node commits each result before starting the next call.

If a batched result append fails, the node retries the rows one at a time in order.
It stops at the first failing row and raises that row's error. A read or validation
failure before the append stops the run immediately. After a definite
append failure, the results and pipeline records for the successful prefix stay
stored, as they do with per-row commits. After an ambiguous reply (the service may
have accepted some of the batch's rows), the ordered retry publishes a pipeline record
for every row before the first failing row, including a row the service had already
accepted (the retry finds it stored and does not append it again). Only a row the
service accepted beyond that prefix, from the failing row on, can stay stored with
no pipeline record pointing to it; a later run finds it by input hash as a cached
result. No pipeline record ever points to a result that is not stored.

A failed batched pipeline-record append also retries the records in order. The
records before the first permanent failure stay published. The results were
committed first, so later runs can reuse them even if publishing their records
failed. An interrupted node run withdraws its still-pending results and pipeline
records. Results and records already committed stay stored.

A connection resolves a table by name and checks its recorded path when it finds
the table. Later operations use the resolved table ID. Each new write scope
resolves the names it uses again, so a replacement between runs is picked up.

### A lease left behind

A process that stops in the middle of a run (killed, or a lost connection) leaves its
lease held, and every later run is refused. Once you are sure that writer has stopped,
and every write it sent has settled, clear the lease by the project, dataset and table
id the refusal named (its message spells out the call):

<!-- docs-test: skip -->
```python
import spiral

from orcapod.databases import spiraldb_lease

spiraldb_lease.clear(
    spiral.Client(),
    "<project>",
    "<dataset>",
    "<table id from the refusal>",
    confirm_writer_stopped=True,
)
```

`spiral.Client()` connects to the default service. When the job's connector was made
for another service address (`SpiralDBKeyedConnector(..., overrides={"server.url": ...})`),
make the client for that same address, with a sign-in allowed to update the dataset:
a client of another service does not find the table id. Only the dataset's newest lease
table can be cleared: any other table id is refused and nothing is written.

The run verifies each acquired lease at its first write. Clearing a lease while its
writer is still running is unsupported and can let a second writer in while the first
is still writing. Each lease is a small keyed table of the dataset. Keep all generations,
including released ones, because removing a generation by hand can let two writers in.

## Saving and loading a job

A job saved using `SpiralDatabase` records its concrete backend. A job on the keyed
backend records `connector_type: spiraldb_keyed` along with the project, dataset,
connection overrides and `writable: true`. It saves no credentials. A change to the
default backend leaves that saved configuration intact. Supply the recorded backend
when loading the job, using the explicit classes to select it directly.

<!-- docs-test: skip -->
```python
from orcapod.databases import ConnectorArrowDatabase, SpiralDBKeyedConnector

loaded = PipelineJob.load(
    "experiment.json",
    database=ConnectorArrowDatabase(
        SpiralDBKeyedConnector("my-project-123456", "pipeline_results", writable=True)
    ),
)
```

Use a writable connector for a job saved with `writable=True` and a plain connector
for a job saved with a plain `SpiralDBKeyedConnector`. The two modes read different
tables. Loading a job saved with the retired `spiraldb` type raises an error naming
`spiraldb_keyed`.

## Limits

- In a writable run, the first key check for an existing table reads its whole
  key column if the lease has yet to index it. The next check after index
  invalidation scans it again. Routine checks use the lease's key index, which
  successful appends update without a rescan. Each read of stored rows reads the
  whole table, so these reads grow with the table's history.
- Only a job run writes the SpiralDB database: a cached source over it is read within a
  run. A
  way to hold the lease outside a run is planned (ITL-1849).
- Status and logging observers do not write to SpiralDB: they raise
  `SpiralDBObserverNotSupportedError` at setup; give them another database such as
  Delta.
- The database does not take over tables it did not write.
- A column the database cannot keep (a null struct, a duration, a nested logical type) is
  refused before anything of its table is written, naming the column. The other databases are compared type by type in
  [Data types per database](../reference/database-types.md).
