# SpiralDB as a Job's Database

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

`SpiralDBConnector(project_id, dataset, writable=True)` opens one dataset as a writable
SpiralDB database. Wrap it in `ConnectorArrowDatabase` and use it as the job's database, its separate result
database, or a cached source's database:

<!-- docs-test: skip -->
```python
from orcapod import PipelineJob
from orcapod.databases import ConnectorArrowDatabase, SpiralDBConnector

database = ConnectorArrowDatabase(
    SpiralDBConnector("my-project-123456", "pipeline_results", writable=True)
)
job = PipelineJob(name="experiment", database=database)
```

Signing in is spiral-sdk's: the `SPIRAL_*` environment variables, or a saved
`spiral login`. Without `writable=True`, a `SpiralDBConnector` reads existing keyed tables
(a `SpiralDBTableSource`) and writes nothing.

Each stored table is one keyed table of the dataset, named from its path (a readable
part of the path and a digest of all of it). Its metadata records the full path, the
layout, the data context and the columns, so a table under that name that another
writer made for something else is refused, never written over. The database reads
and writes only the tables it made: it does not take over a table it did not write.

## One writer at a time

The SpiralDB database has one writer at a time. Every run of a job (`job.run()`,
`job.run_async()`, a job node's `run()`) that writes the dataset holds its **writer
lease** while it writes, and releases it when the run ends, also when it fails. A run
whose database and result database are on one dataset takes one lease.

The lease is taken at the run's first write, not when the run starts:

- **When the run starts**, it looks at the dataset's newest lease: one listing of the
  dataset (several requests for a dataset of many tables), an open of the newest
  listed lease table and a look for the next one, about half a second or more on the
  service; nothing is read from the lease. The same listing is the run's view of the
  dataset's tables. The run reads the stored tables as it needs them, with no lease.
- **At its first write** to the dataset (a table created or rows appended), the run takes
  the lease. A run that writes nothing (a rerun with nothing new, a `REPLAY` run, a
  load-only run) takes no lease: only the look at the start.
- **A side-effect node** (a `SideEffectPod` node, or a function node whose pod takes the
  invocation context) reads its invocation log without the lease and takes it just
  before its first delivery, or its function's first call. With nothing to deliver it
  takes no lease.

The lease is refused, with nothing written by that write, nothing delivered and no
function called, in two cases. Another run holds it: `LeaseBusyError`, naming the
lease's table id and who holds it. Or another writer took the lease after this run
started (and may have written since): `LeaseChangedError`, a `LeaseBusyError`, because
what the run read of that dataset may be out of date; run again. So what a run read of
a dataset is what that dataset held when the run first wrote it. The check is per
dataset: a refused write to one dataset does not undo the run's earlier writes to
another, which stay stored under that dataset's lease. The lease is refuse-only: the second
writer does not wait and never takes the lease over, and a lease does not expire.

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
load-only run of a job writes no node's table, so it takes a lease only when a cached
source it reads stores new rows. A run takes one lease per dataset of one service, also
when several of its writes start at once on several threads: writable connectors
whose client reaches the same service share it, whether their address was left to the
default or given (`overrides={"server.url": ...}`).

The run checks for stored keys using an index shared by its writable connectors.
Every write any of them commits, from any thread, updates it, and so does the run's
listing of the dataset's tables: a side-effect receipt or a table written during the
run is seen at once by every later lookup of the run. After an append whose outcome
is unknown (a lost reply), the index is read again from the table as it is then.
Every writer must respect the dataset's lease. Writes from outside the lease can
invalidate the index and are unsupported.

A job node's `run()` commits a function node's writes in batches (every 100 rows and
at the node's end, as `job.run()` does) when every database the node commits to (its
pipeline database, its result database, and its ephemeral result database when its
results are ephemeral) is a writable SpiralDB database or an `InMemoryArrowDatabase`,
and at least one is a writable SpiralDB database. Any other store among them (Delta,
SQL, PostgreSQL) keeps the node committing after every row, so another reader of that
store sees each result as soon as it is stored. If a batched result append fails, its
rows are appended one at a time, in order, up to the first that fails: the results
before that row and their pipeline records stay stored, as a node committing after
every row keeps them, and the run stops with that row's error. For a definite
failure, the rows that stay stored are those a node committing after every row
keeps. After an ambiguous reply (the service may have accepted some of the batch's
rows before the reply was lost), the ordered retry still publishes a pipeline record
for every row before the first failing row, including a row the service had already
accepted (the retry finds it stored and does not append it again). Only a row the
service accepted beyond that prefix, from the failing row on, can stay stored with
no pipeline record pointing to it; a later run finds it by input hash as a cached
result. No pipeline record ever points to a result that is not stored.

A connection resolves a table by name and checks its recorded path when it finds
the table. Later operations use the resolved table ID for that connection.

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
for another service address (`SpiralDBConnector(..., overrides={"server.url": ...})`),
make the client for that same address, with a sign-in allowed to update the dataset:
a client of another service does not find the table id. Only the dataset's newest lease
table can be cleared: any other table id is refused and nothing is written.

The run verifies each lease when it takes it, and once more before its first write
when 60 seconds or more passed since (a lease taken at the first write is verified
once). This skip is interim, until ITL-1901 settles how a lease is verified.
Clearing a lease while its writer is still running is unsupported and can let a second writer in while the first
is still writing. Each lease is a small keyed table of the dataset. Keep all generations,
including released ones, because removing a generation by hand can let two writers in.

## Saving and loading a job

A job saved on the SpiralDB database records the connector (`connector_type`, project,
dataset, the service address and `writable: true`), never a credential. A connector is not rebuilt from
a saved file: give it again when loading, as for every connector database:

<!-- docs-test: skip -->
```python
loaded = PipelineJob.load(
    "experiment.json",
    database=ConnectorArrowDatabase(
        SpiralDBConnector("my-project-123456", "pipeline_results", writable=True)
    ),
)
```

A job saved on the SpiralDB database is loaded with a writable connector, and one saved
on a plain
`SpiralDBConnector` with a plain one: the load refuses the other kind, since the two
read different tables.

## Limits

- Each check of which rows a table holds reads the table's whole key column, and each
  read of stored rows reads the whole table, so the cost of a run grows with the
  table's history.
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
