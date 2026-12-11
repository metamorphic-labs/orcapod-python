# Keyed SpiralDB as a Job's Database

A job can keep everything it stores in a SpiralDB dataset: function results, pipeline
records, operator caches, cached sources and side-effect logs. Open the dataset as a
**writable SpiralDB database** and give it to the job as any other database.

!!! warning "Provisional in 0.4.0"
    The writable SpiralDB database is provisional. The format of its tables (how a table is named,
    what its metadata records, how values are encoded) may change in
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

Orcapod assumes **one writer process per keyed dataset at a time**. Concurrent
writers are unsupported. If two processes write to the same dataset, they can
store duplicate results, deliver side effects twice, or overwrite a cached
source where a conflicting write would previously have been refused.

Within one process, starting a second independent execution on the same dataset
while a run holds its write scope is also unsupported. This includes starting it
inside a function or a task it starts, or calling `execute()` directly on another
job's sink. Orcapod does not always refuse the second execution.

A job run opens one write scope per writable dataset before checking sources.
Connectors in the run that reach the same service, project and dataset share the
scope. A second scope for the same project and dataset in the process raises
`SpiralDBScopeOpenError`, including when another thread tries to flush during a
run. A direct flush or a cache write outside a run opens a scope just for that
call and discards its state afterward. A standalone async pod execution
shares one scope per dataset across its nested caches and concurrent rows.

The scope lists the dataset once on first use. Its connectors share the table
catalog, stored key index and recent whole-table reads. A commit updates
the shared state so subsequent reads see new tables and receipts. After an
append with an unknown outcome, the next key lookup refreshes the affected
index from the service.

### Optional write lock

`SpiralDBKeyedConnector(..., write_lock=provider)` accepts a `WriteLock` provider
from `orcapod.databases.write_lock`.
`None` uses `NoWriteLock`, which performs no coordination across processes.
When several connectors share a scope, give them the same custom provider.
A scope calls `provider.acquire(project_id, dataset)` before the first table
create or append. It also acquires the lock before a tracked side effect's
first delivery or a context-taking function's first call. The call returns a
handle whose `release()` method runs when the scope ends, including on failure.
An acquisition error reaches the caller unchanged and prevents the write or
delivery. A scope that has no writes or effects to perform never acquires the lock.

Another process can write the dataset before the lock is acquired. When a shared
provider's lock is first acquired, the scope therefore discards what it has read
and checks again which keys each written table holds. A row another process wrote
first is never overwritten. With `NoWriteLock`, no other process is expected, and
the scope keeps its reads. Concurrent pipeline publishing needs this lock across
processes (see [Pipelines and Jobs](pipeline-job.md#publishing-from-several-places-at-once)).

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
failure before the append stops the run immediately. If the ordered retry runs
to completion, including when it stops on an ordinary append error, the results
and pipeline records for the successful prefix stay stored. After an ambiguous
reply (the service may have accepted some of the batch's rows), this prefix
includes results the retry finds already stored. An already accepted result
beyond the prefix can stay stored without its pipeline record.

If a `KeyboardInterrupt` or another `BaseException` interrupts the ordered
retry, even a result confirmed earlier in the retry can remain stored without
its pipeline record. A later run can reuse stored results by input hash and
write their missing pipeline records. No pipeline record ever points to a
result that is not stored.

A failed batched pipeline-record append also retries the records in order. The
records before the first permanent failure stay published. The results were
committed first, so later runs can reuse them even if publishing their records
failed. An interrupted node run withdraws its still-pending results and pipeline
records. Results and records already committed stay stored.

A connection resolves a table by name and checks its recorded path when it finds
the table. Later operations use the resolved table ID. Each new write scope
resolves the names it uses again, so a replacement between runs is picked up.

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

- In a write scope, a key check scans the whole key column of a table with rows
  when the scope has neither an index nor reusable keys from an earlier read or
  append. This can happen on the first check or after a failed append invalidates
  the index. Successful appends update the index, and later checks reuse it
  across flushes. Outside a write scope, every check for one or more keys in a
  table with rows scans the key column. Reads of stored rows load the whole
  table and can be reused within a write scope under a 256 MiB budget.
- Status and logging observers do not write to SpiralDB: they raise
  `SpiralDBObserverNotSupportedError` at setup; give them another database such as
  Delta.
- The database does not take over tables it did not write.
- A column the database cannot keep (a null struct, a duration, a nested logical type) is
  refused before anything of its table is written, naming the column. The other databases are compared type by type in
  [Data types per database](../reference/database-types.md).
