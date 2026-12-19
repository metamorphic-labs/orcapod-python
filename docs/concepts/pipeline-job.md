# Pipelines and Jobs

Applying a [function pod](function-pods.md) or an [operator](operators.md) to a
[stream](streams.md) directly computes in memory and keeps nothing. A **`PipelineJob`** runs
the same steps against a database: every function result is stored, and a later run computes
only what is not stored yet. Operator steps are not stored by default; they run again on
every run. A **`Pipeline`** is the description of the steps on its own, without
data or a database, from which several jobs can be made.

For a guided introduction see the tutorial, [Part 5](../tutorial/05-pipeline-job.md) and
[Part 6](../tutorial/06-reruns-and-caching.md). This page gives an overview of jobs and
blueprints. How a run behaves in detail (the run summary, failed rows, load-only runs, what
a second run runs, commits, saving and loading) is in the
[`PipelineJob` section of Function Pods](function-pods.md#pipelinejob-database-backed-cached-execution).

## A job: record, then run

```python
from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource


@function_pod(output_keys="bmi")
def compute_bmi(weight: float, height: float) -> float:
    return weight / height**2


def mice(rows):
    return DictSource(data=rows, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")


cohort_a = [
    {"subject_id": "mouse_01", "weight": 25.3, "height": 0.12},
    {"subject_id": "mouse_02", "weight": 22.1, "height": 0.10},
]

database = InMemoryArrowDatabase()

job = PipelineJob(name="bmi", database=database)
with job:
    compute_bmi.pod(mice(cohort_a), label="bmi")
job.run()

print(job.bmi.as_table().sort_by("subject_id").to_pylist())
# [{'subject_id': 'mouse_01', 'bmi': 1756.9444444444446}, {'subject_id': 'mouse_02', 'bmi': 2209.9999999999995}]
```

Use `job.bmi` to reach the node labeled `bmi`. Use `job.nodes[label]` for exact-string
lookup, including labels held in a variable, labels that cannot be written as
Python identifiers, labels starting with `_`, and labels that collide with an
existing attribute such as `run` or `publication`. Use `sorted(job.nodes)` to
list the labels.

Python normalizes identifiers to NFKC when parsing dot expressions, so dot access
can select a different saved label. For example, `job.K` looks up `K`, while
`job.nodes["K"]` looks up the exact string `"K"`. The same rule applies to a
read-only view and its `view.nodes[label]` mapping.

The three stages:

1. **Create** the job with a `name` and a `database`.
2. **Record** inside the `with` block. Pods and operators applied there are not executed;
   the job notes which step is applied to which stream. Sources may be created inside or
   outside the block.
3. **Run** with `job.run()`. The recorded steps execute in dependency order and each
   function result is written to the database. `run()` returns a `RunSummary` (also kept as
   `job.last_run`) that counts, per function node, the rows computed, read from the database
   and failed; see
   [Reading the run summary](function-pods.md#reading-the-run-summary).

Among `job.run()`'s optional arguments, the tutorial
[Handling errors](../tutorial/handling-errors.md) demonstrates `orchestrator=` (for example
`SyncPipelineOrchestrator(error_policy="fail_fast")` to stop at the first failing row; the
default policy skips failed rows and continues) and `observer=` (`StatusObserver`,
`LoggingObserver`) to record what happened during the run. Both observers raise
`SpiralDBObserverNotSupportedError` at setup if given a SpiralDB database, so give them
another database such as Delta (ITL-1540). If a built-in observer cannot encode or write
an event, the failure is logged, the run continues, the summary counts the lost events
per observer kind in `lost_observer_events`, and one `ObserverEventsLostWarning` is
issued at the end of the run (ITL-1556). An observer only watches: one
that changes the job, its nodes or its bound sources during a run is unsupported, and what
the run then does is undefined (ITL-1369). `load_only=True` fills the nodes
from what is already stored and computes nothing; see
[Loading without computing](function-pods.md#loading-without-computing-runload_onlytrue).

Use `await job.run_async()` or pass an `AsyncPipelineOrchestrator` to `job.run()` to
execute nodes concurrently. Each function pod defaults to a limit based on the usable
CPU count, clamped to 1–16 in-flight calls during an async run. The
[function pod concurrency settings](function-pods.md#limiting-in-flight-calls) show how
to choose a limit for a particular pod.

## Nodes

Each recorded step, and each source, is a **node**. `job.nodes` maps a node's name to the
node:

| Kind of step | Name in `job.nodes` |
|---|---|
| Source | Its source name, or the origin node's label for a stored-result source without an explicit `source_id` |
| Function pod | The `label=` passed when it was applied; otherwise the function's name |
| Operator | The operator's class name (`Join`, `GroupBy`), numbered when there are several (`SelectDataColumns_1`) |

```python
print(sorted(job.nodes))
# ['bmi', 'mice']
```

The order in which `job.nodes` lists its names is not meaningful and can differ between
Python sessions. Use `job.<label>` for labels that are Python identifiers and do
not conflict with a job attribute. Use `job.nodes[label]` for any label.

A node is a stream: `output_schema()`, `keys()`, `iter_data()`, `as_table()` and
`as_pandas_df()` work on it, and show the rows of the job's **current run** in this Python
process. Read nodes after `run()`: before it, every node other than a source is empty
(`as_table()` returns no rows; `head()` and the notebook preview say the node has not run).
A run fills a node also when every result is read from the database and nothing is computed.

Three more things a job node offers:

- **`get_all_records()`** returns every record this step of the job has stored, including
  rows computed by earlier runs of the same job over the same source with other inputs.
  Pass `columns={"meta": True}` to include the record of each call (function name and
  version, time, Python version).
- **`as_source()`** returns a `DerivedSource` that selects the most recent readable
  stored record per input lineage. You can use it as the input of another pipeline
  even before the node has run in this process.
- **`upstreams`** and **`label`** let you walk the pipeline backwards.

Saving a job with an `as_source()` input over Delta Lake storage records the
upstream node's storage location. `PipelineJob.load()` and
`PipelineRepository.load()` reconnect such an input when they can open the saved
Delta tables with their own storage settings. For an S3 location the saved
location also names the store's endpoint (never its credentials): a reader whose
settings select another endpoint is not connected to it. If a saved location is
unavailable, or on another endpoint, loading warns and leaves the slot unbound. Warnings when reading a
reconnected input identify the receiving slot. An `as_source()` input over
connector-backed storage saves no location: loading leaves its slot unbound, and
you rebind it by hand (ITL-2079).

As a stopgap pending ITL-1559, a job cannot absorb steps from another job by
capturing compiled nodes or other streams that depend on the other job's
bindable source slots (`SourceJobNode`). The same restriction applies to
standalone `SourceJobNode` objects, even when unbound. Pass the source itself to
record a new chain, or use `node.as_source()` to read the stored results of an
earlier job. A job can pass its own slots directly into new steps while their
original bindings are in place. The ITL-1559 stopgap refuses streams built
outside the job over one of its own slots. Build the step from the slot inside
the job, or pass the source itself. A schema-only `SourceNode` declares an
independent slot for each job.

## Inspecting a saved job as sources

Pass `read_only=True` to `PipelineJob.load()` to inspect configured sources and stored
results. Stored results remain readable even when the original function code or source
data is unavailable. This provisional option warns when first used in a process. The
view refuses `run()` and `run_async()`, including load-only runs. If the
job was saved with a separate result database, pass it as `result_database=` to
read those function results. Without that argument the function results are
unavailable.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

with TemporaryDirectory() as directory:
    saved = Path(directory) / "bmi.json"
    job.save(saved)
    view = PipelineJob.load(saved, database=database, read_only=True)
    print(view)
    # Read-only job 'bmi' (provisional) — configured sources open on access
    #   See .nodes for readers, .unavailable for reasons and .diagram() for the graph.
    print(view.nodes)
    # Job sources and stored results
    #   'mice' (source) — reader configured from the saved source
    #   'bmi' (function pod) — reader configured (matching rows checked on read)
    print(view.bmi)
    # Stored results from job 'bmi' · 'bmi' (function pod)
    #   Tags (subject_id: str)
    #   Data (bmi: float)
    print(sorted(view.labels))
    # ['bmi', 'mice']
    print(sorted(view.nodes))
    # ['bmi']
    print(sorted(view.unavailable))
    # ['mice']
    print(view.bmi.as_table().sort_by("subject_id").to_pylist())
    # [{'subject_id': 'mouse_01', 'bmi': 1756.9444444444446}, {'subject_id': 'mouse_02', 'bmi': 2209.9999999999995}]
    print(view.diagram())
    # Job 'bmi': 2 nodes
    #   mice (source)
    #   bmi (function pod) <- mice
```

In a notebook, put `view` or `view.diagram()` at the end of a cell to see the saved
graph. Select a node to see its schema and whether a reader is configured.
Drawing the diagram uses saved source and schema metadata. Stored-result readers
check for matching rows when used.
Display a stored source such as `view.bmi` to see its columns and the same
stored-row preview as `head()`. For columns with logical types, the notebook shows the
saved schema and leaves row previews to an explicit `head()` call.

`view.labels` lists the saved graph labels. Use `view.bmi` for attribute access
or `view.nodes[label]` for exact-string lookup. If a source slot name is also
another node's label, use the source's graph label.

Looking up a configured source opens it under the reader's own access to the
file or table and bypasses source caches. Reading stored results opens no
configured sources. Enumerating the readers or unavailable entries checks every
slot. In-memory source rows are omitted from saved jobs.

The view exposes stored results for functions with a saved run key and a result
database. A view opened from a job file can also expose operators with an existing
cache. A view of a publication exposes no operator rows: neither its operators
nor a source slot bound to an operator's stored results, which it reports
unavailable. These stored sources preserve the identity, Arrow schemas, provenance and
row selection of `node.as_source()` and can feed another job. A stored-result
source whose database has no matching rows raises `RuntimeError` when read. A job
that uses one saves and publishes as it would with `node.as_source()` of the
normally loaded job; the saved binding records the upstream job's dependencies as
its saved graph holds them, for the check against feedback between jobs.

`view.unavailable` explains why a source or result is unavailable. Looking up
an unavailable entry in `view.nodes` raises `KeyError` with its reason. Attribute
access raises `AttributeError` unless the label collides with an existing
attribute such as `view.run`, which takes precedence.
Pass the original database instance for in-memory results and supply connector
databases explicitly. A saved Delta database can be reopened from its configuration.

## The database

Any Orcapod database can hold a job's results. Two are used most:

- **`InMemoryArrowDatabase()`** keeps results for the lifetime of the Python process. Use it
  for experiments and tests.
- **`DeltaTableDatabase("some/directory")`** writes [Delta Lake](https://delta.io/) tables
  under a directory, and is what makes results survive between sessions. It keeps every
  type Orcapod uses: where Delta has no column type or would change it (an unsigned
  integer, a nanosecond timestamp, `float16`, a fixed-size list, a list's item name), the
  column's Arrow type is recorded and restored on read. It refuses, naming the column, the
  few types Delta cannot hold at all (`decimal256`, an interval), a map whose key or item
  field is not named `key` / `value`, and a new column holding only nulls with no type.

No database gives a column back as another type: each keeps a type exactly or refuses it
before anything of the table is written. [Data types per database](../reference/database-types.md)
lists every type for every database.

On disk the layout is `<directory>/<job name>/<function name>/...` for each function, plus
`<directory>/<job name>/_result/...`. The job's `name` is the top level, so jobs with
different names over one directory do not see each other's results, unless they are given
one result database (below). Deleting the directory,
or a job's subdirectory, is safe: the next run of a newly built job, for example in a new
Python session, recomputes what is missing. A job object that has already run holds its
run and computes nothing on a second `run()`.

A job created without a database can be recorded but not run. Give it one later with
`job.bind(database=...)`; `run()` without a database raises `ValueError`.

A step recorded with `ephemeral=True` (`pod(stream, label="...", ephemeral=True)`) is the
exception: its results are held for the session in the job's in-memory ephemeral database and
not stored. [Ephemeral Results](ephemeral-results.md) explains when to use it.

### Sharing function results between jobs

A function's results depend only on the function and its input values, not on the job
that computed them. Give several jobs one **result database** and they share them:
`PipelineJob(name=..., database=..., result_database=...)`. The function results are
stored in the result database as it is given, at `<function name>/...`, with no job name, so
a job computes only the inputs no job sharing it has stored. Pass a view, such as
`results.at("shared")`, to put them under a folder of your choice.

```python
results = InMemoryArrowDatabase()
shared_calls = []


@function_pod(output_keys="bmi")
def shared_bmi(weight: float, height: float) -> float:
    shared_calls.append(weight)
    return weight / height**2


for study_name in ["study_1", "study_2"]:
    study = PipelineJob(
        name=study_name, database=InMemoryArrowDatabase(), result_database=results
    )
    with study:
        shared_bmi.pod(mice(cohort_a), label="bmi")
    study.run()
    print(study_name, study.bmi.as_table().num_rows, len(shared_calls))
# study_1 2 2
# study_2 2 2

print(sorted({path[0] for path in results.list_table_paths(())}))
# ['shared_bmi']
```

`study_2` computed nothing: both rows were in the result database. Without
`result_database` (the default) the results are kept in the job's own database at
`<job name>/_result/...`, as above. `job.bind(result_database=other)` changes it, and
`job.bind(result_database=None)` puts the results back in the job's own database.

Only function results are shared. What the job's nodes store stays the job's own, under
its database and name, whatever `result_database` is: each function node's pipeline records
(which rows the job read), an operator's cache and a side-effect pod's log. So a job still
reads only its own rows: two jobs over different sources share one result table, and each
job's nodes, their `as_source()` and a loaded job show the rows of that job's inputs only.
A `CachedSource` is not a node of the job: its cache is kept in the cache database and at
the path it was created with, whatever job reads it, so two jobs given one `CachedSource`
(or one cache database and path) share its cache.

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

!!! warning "Provisional"
    In 0.4.0, function pods that take the invocation context (`ctx_arg`) are provisional.
    Their identity, when they are called, and where their results are stored may change
    in a later version. Stored tables at the pod and downstream may move, and a side
    effect may be repeated once after an upgrade.

Every run reads a function node's stored tables (its result table and its pipeline
records) as they are when the node starts: results that another job, or another handle on
the same database (a second `DeltaTableDatabase` over the same directory, another
process), committed before then are reused, not computed again. `get_all_records()` and
the first read through `as_source()` likewise read the tables as they are at that read.
After `as_table()` or row iteration caches the results, reads reuse those rows until
`check_for_new_data()` refreshes them. A downstream job checks its sources at the start
of each run.
For a `DeltaTableDatabase` each costs one read of each of the node's tables' logs: once
per node and run, or per read call, never per row. Each node looks at its own tables, so
two nodes of one job that share a result table each read its log once in a run.

Results committed **while** a node runs are another matter. The window opens when the node
starts and reads its tables, and closes at its next run or stored read, or when it
commits that table itself: a result another job commits in between is not seen by this
run, which computes that input again. For an ordinary function this costs only time
(both jobs store the same result). For a function that takes the invocation context, it
means **each of two jobs that run at the same time over the same input can perform the
action**: nothing reserves an input while it is being computed. Do not run two such jobs
over the same inputs at once.

A `DeltaTableDatabase` notices a newer version of a table, but not a table deleted and
recreated at the same path that happens to have the same version number: a handle that
had loaded the old table keeps reading it (ITL-1413). Open a new database object after
replacing a table.

A function that takes the invocation context (`ctx_arg`) can perform an external action.
A job calls the function once per distinct input, even when rows have different tags.
This rule is provisional. In an async
run, overlapping rows at one node give the first call time to store its result before
checking for it again. Jobs that share a result database share stored results. A row can
call the function again if the result was discarded or deleted. To perform an action for
each row, use a
[`SideEffectPod`](function-pods.md#side-effects-in-a-job-delivered-by-a-run-never-by-a-read).

### Reading a job's databases

Three read-only properties say where a job keeps what it writes. Change the first two with
`job.bind(...)` and the third with `job.set_ephemeral_database(...)`.

- `job.database`: the database the job writes its nodes' records to (each function node's
  pipeline records, operator caches, side-effect logs), under the job's name, and its
  function results too unless `result_database` is set. `None` for a job created without
  one, and for a loaded job whose saved database binding could not be opened (bind one with
  `job.bind(database=...)`).
- `job.result_database`: the separate database for function results, as given, or `None`
  when the results are kept in `job.database` under `<job name>/_result`. Also `None` for a
  loaded job whose saved separate result database could not be opened; its function results
  are then not read from `<job name>/_result` either (bind one with
  `job.bind(result_database=...)`).
- `job.ephemeral_database`: the database that holds the results of ephemeral steps for the
  session, or `None` while the job has none. It is never saved: a loaded job starts with a
  new one.

```python
print(job.database is database, job.result_database, job.ephemeral_database)
# True None None
print(study.database is not None, study.result_database is results)
# True True
```

### Result commit ordering

A function node publishes its pipeline records after the referenced results
commit, also when the results are in a separate result database. Failed result batches
withdraw their pending pipeline records.
`NoOpArrowDatabase` explicitly discards results and still allows pipeline
bookkeeping to be written.

### Connector databases

A `ConnectorArrowDatabase` stores a column only when its connector can store it as written.
Each connector states which columns those are, and anything else is refused with
`UnstorableColumnError` before anything of the table is written.

The SQL connectors store a column only when they read it back with the same Arrow type (text
and binary columns come back as `large_string` and `large_binary`, the types Orcapod uses):

| Connector | Column types it stores |
|---|---|
| `SQLiteConnector` | `bool`, `int64`, `double`, `large_string`, `large_binary` |
| `PostgreSQLConnector` | `bool`, `int32`, `int64`, `float`, `double`, `large_string`, `large_binary`, `date32`, `timestamp[us]`, `timestamp[us, tz=UTC]` |

A non-null column is created `NOT NULL` and reads back non-null. SQLite refuses a
`double` column holding a NaN or `-0.0`, which it would read back as NULL and `0.0`. Any
other type (lists,
structs, dates or timestamps on SQLite, narrower integers and floats, logical types) is
refused. PostgreSQL also refuses column names and explicit table identifiers longer than
63 bytes, which it would truncate (`UnstorableTableNameError` for a table).
SQLite and PostgreSQL stores generate table names within 63 bytes from the node's
path, using a readable hint and a digest of the full path. Use `SpiralDatabase` to
store job tables in SpiralDB. See [Keyed SpiralDB as a Job's Database](spiraldb-keyed-database.md). The full list,
type by type, is [Data types per database](../reference/database-types.md).

Orcapod's own stored tables hold such columns. A function node's result table holds
list-valued columns for the declared output names and executor details. A side-effect node's log holds a UTC
timestamp and `__data_context`. An operator cache holds `__data_context`, the row's entry id
and a UTC timestamp, the time the row was first stored (`__recorded_at`). A cached source
holds `__data_context` too. So a job refuses these nodes when it is built, or when a database
is attached to them, before anything runs:

- every function node, on SQLite and PostgreSQL;
- every side-effect node, on SQLite;
- every operator node with caching on (`CacheMode.LOG` or `REPLAY`), on SQLite: the SQLite
  connector has no column type for a timestamp (adding one is ITL-1482);
- every node that stores anything, on a plain SpiralDB connector (a writable SpiralDB database
  keeps them all).

An operator cache or cached source on a SQL connector is also refused when it is written, before
anything is stored, if one of its own columns has a type or name the connector does not store. On
PostgreSQL that is every operator cache with caching on: its system-tag column names
(`_tag_source_id::` and a 64-character hash) are longer than 63 bytes. Connector store table names
use a readable path hint and a digest of the full path, so long paths fit the SQLite and PostgreSQL
table-name limits. These generated names do not change the separate column-name restrictions.
Reading an existing table with `PostgreSQLTableSource` is unaffected. Use
`InMemoryArrowDatabase` or `DeltaTableDatabase` for such jobs. Storing these columns on
connector databases is planned for a later release.

```python
from orcapod.databases import ConnectorArrowDatabase, SQLiteConnector
from orcapod.errors import UnstorableColumnError

sqlite_database = ConnectorArrowDatabase(SQLiteConnector(":memory:"))
sql_job = PipelineJob(name="bmi", database=sqlite_database)
try:
    with sql_job:
        compute_bmi.pod(mice(cohort_a), label="bmi")
except UnstorableColumnError as exc:
    print(exc)
# node 'bmi': a SQLiteConnector database cannot store column '__pf_var_output_keys' of Arrow type large_list<...>: SQLite has no column type for it. Use an InMemoryArrowDatabase instead; docs/reference/database-types.md lists what each database keeps.
```

## What a re-run computes

A stored result is reused when the function's identity (its name, its output schema and its
**major** version), the input values of the row, and the job's name and database (or the
result database it shares, see above) are all unchanged. Which source, and which steps before the function, the values came through does
not matter.

```python
cohort_a.append({"subject_id": "mouse_03", "weight": 27.8, "height": 0.11})

calls = []


@function_pod(output_keys="bmi")
def compute_bmi(weight: float, height: float) -> float:
    calls.append(weight)
    return weight / height**2


job = PipelineJob(name="bmi", database=database)
with job:
    compute_bmi.pod(mice(cohort_a), label="bmi")
job.run()

print(job.bmi.as_table().num_rows, len(calls))
# 3 1
```

Three rows in the result, one call: the two rows stored by the first job were reused, even
though `compute_bmi` was defined again. The function's source code is not part of its
identity. **Editing a function body does not recompute its results**; raise the major
version (`@function_pod(..., version="v1.0")`; the default is `"v0.0"`) when you change what
a function computes. See [Identity & Hashing](identity.md#change-detection).

Running the same job object again does even less. A node that already holds a current run
is not run again, so a second `job.run()` computes, reads and writes nothing:

```python
print(job.run())
# Run of job 'bmi': nothing to do; every node holds a current run.
#   bmi: 3 rows: held from the previous run
```

Each run first asks every source it reads whether its data changed (a `CSVSource` checks
its file, for example), and the nodes below a source that changed run again. An in-memory
source such as `DictSource` cannot see its data change: build a new source object and bind
it with `job.bind(sources=...)`. See
[Running again: what a run runs](function-pods.md#running-again-what-a-run-runs) and
[What a source does at a run](sources.md#what-a-source-does-at-a-run).

After committing its own databases, the job flushes each supported attachment that
received a new row from a node during the run. A successful side-effect delivery can
enroll its receipt attachment even when completion tracking is disabled and the same
receipt already exists. The flush publishes anything else pending in that database
object. Scoped views sharing pending writes share one flush. A transaction
failure leaves a tracked delivery receipt in the queue, so the next run can
retry its commit without performing the delivery again.
Automatic attachment flushing covers the built-in Delta, connector, and in-memory
databases and their library-provided views. With a separate opaque third-party
attachment, flush any remaining buffered writes explicitly.

## `Pipeline`: a blueprint without data

A `Pipeline` records steps the same way, but has no database and never runs. It is a
**blueprint**. Its sources become named slots, and a job is made from it by filling them:

```python
from orcapod import Pipeline

pipeline = Pipeline("bmi")
with pipeline:
    compute_bmi.pod(mice(cohort_a), label="bmi")

cohort_b = [{"subject_id": "mouse_11", "weight": 24.0, "height": 0.11}]

job_a = PipelineJob.from_pipeline(pipeline, database=database, sources={"mice": mice(cohort_a)})
job_b = PipelineJob.from_pipeline(pipeline, database=database, sources={"mice": mice(cohort_b)})
job_a.run()
job_b.run()

print(job_a.bmi.as_table().num_rows, job_b.bmi.as_table().num_rows)
# 3 1
```

`sources` maps each recorded slot name to the source to use. A source bound to a slot
must have the slot's tag and data columns
with the same Arrow types (a column the slot declares nullable also accepts a non-null one);
any other source raises `SourceSpecMismatchError`, and an unknown slot name raises
`ValueError`. A slot made from a source keeps that source's Arrow types, so an `int32`
column refuses an `int64` source. A slot declared with Python types (`SourceNode(name,
tag_schema=Schema({...}), data_schema=Schema({...}))`) means one Arrow type per Python type
(`int` is `int64`, `datetime` is `timestamp[us, tz=UTC]`); to accept other widths, units or
zones, declare the slot with Arrow schemas (`tag_schema=pa.schema([...])`). Binding a source
never changes a node's schema or where its results are stored.

A binding must be independent of every bindable source slot and every node
of its own job, including dependencies reached through operators,
`node.as_source()`, or other source wrappers. As a stopgap pending ITL-1559,
Orcapod checks this when binding, when reading the slot directly, and before
each job or node run, including a load-only run. This also protects the schema
and hash lookups needed to construct an `as_source()` result. Pass the
underlying source, or use another job's `node.as_source()` to read stored results.
The stored-result source still uses its origin's schema and keys, so Orcapod
checks the origin's inputs across jobs. If those inputs reach another node in
the receiving job, the error names that node and the receiving slot. If those
inputs form a cycle, the error names the slots in the cycle. A side-effect node
also checks its bindings when read before its first run.

```python
from orcapod.errors import SourceSpecMismatchError
from orcapod.operators import SelectDataColumns

projection = SelectDataColumns(["weight", "height"])(job_b.mice)
try:
    job_a.bind(sources={"mice": projection})
except SourceSpecMismatchError as error:
    print(error)
# Binding source slot 'mice' to a source that depends on source slot 'mice' is not supported yet (ITL-1559). Pass the underlying source, or use a non-slot node's as_source() to read stored results.
```

A job made without sources has **unbound** slots. It can still be run: nodes that depend on
an unbound source are skipped, and `job.unbound_sources` lists what is missing. Bind later
with `job.bind(...)`:

```python
job_c = PipelineJob.from_pipeline(pipeline, database=database)
print(job_c.unbound_sources)
# ['mice']

job_c.bind(sources={"mice": mice(cohort_b)})
print(job_c.unbound_sources)
# []
job_c.run()
print(job_c.bmi.as_table().num_rows)
# 1
```

When you run a specific node with `job.nodes[label].run()`, an unbound source can block the
target while other upstream branches still run. In a full run, successful upstream writes
are committed before the unavailable view is returned. The view does not undo those writes
or other effects that already happened.

Every job also carries its blueprint as `job.pipeline`.

## Job graph limitations

Orcapod refuses to build a job graph when distinct steps would share an execution vertex (ITL-1767).
This includes a direct self-join alongside a join of two slots bound to the same source, or the
same function pod applied to both slots. Put the conflicting steps in separate jobs or use just
one form in the job.

Within one pipeline or job, a node hash names one node: two distinct nodes with one node
hash are refused, never told apart. A step's inputs are fixed while a live pipeline or job
holds it as a captured input, or as an upstream of one: setting its `upstreams` to other
streams raises `InconsistentSourceError` (following such a change is ITL-1847); build a new
step for the new inputs. The setter of a pipeline's or job's own compiled step
(`job.bmi.upstreams`, for example) still works as before. The same rule holds wherever nodes reach a compiled graph: adding to `job.dag` a node
whose node hash another of its nodes holds, `job.as_pipeline()` of a job whose steps would
give two nodes one node hash, and loading a saved file in which two distinct nodes share one
node hash all raise `InconsistentSourceError`.

The compiled graph is `job.dag` (or `pipeline.dag`), a `CompiledDAG`, which is an `OrcaDAG`;
`job.dag.nodes()` is a `CompiledNodeView`. `job.bmi` gives the node labeled `bmi`. A
pipeline or job has no `graph` attribute. `node in job.dag` answers for the
DAG's own nodes; for any other node, stream or invocation object it raises
`UndefinedGraphMembershipError`, since membership of a node object is not defined yet
(ITL-1559): look the node up by label instead.


## Seeing the graph

!!! caution "In development"
    `Pipeline.diagram()`, `PipelineJob.diagram()`, `PipelineDiagram` and its methods and
    arguments, the look of the picture and the notebook display may change in any release
    without a deprecation period. The first diagram in a Python session issues
    `orcapod.errors.InDevelopmentWarning` once, as a reminder; to silence it, run
    `warnings.filterwarnings("ignore", category=InDevelopmentWarning)` after importing
    it from `orcapod.errors`.

In a notebook, a job or a pipeline shown at the end of a cell draws itself: a diagram of its
nodes (sources, operators, function pods, side-effect pods) and the streams between them,
laid out left to right. It is drawn as wide as the cell, at most 1.25 times its own size; a
diagram that would then be drawn below 0.8 times its size, where its labels get hard to
read, starts at 0.8 times from its left (or top) end, and a shaded edge with an arrow shows
that there is more: click it or drag to move along, or use `fit` to see all of it. Drag to
move it and use the `+`, `−` and `fit` buttons (or Ctrl or Cmd with the mouse wheel) to zoom; from the keyboard, focus the diagram and use the arrow keys
to move it, `+` and `-` to zoom and `0` to fit, and Tab to reach the nodes. Click a node (or focus it and press Enter) to see its
schema: its tag and data columns, the nodes it reads from and, for a job, its run status and
the row counts of the job's last run. `diagram()` makes the same diagram with options, and
`print` shows it as text:

```python
print(job_c.diagram())
# Job 'bmi': 2 nodes
#   mice (source · DictSource · bound)
#   bmi (function pod · compute_bmi · current) <- mice
print(pipeline.diagram())
# Pipeline 'bmi': 2 nodes
#   mice (source)
#   bmi (function pod · compute_bmi) <- mice
```

Each line is a node: its name, its kind, what it is when the name does not say it (the
function of a function pod, the class of a bound source), and for a job its status:

- `not run`: the node has not run in this Python session, or was cleared (`clear_cache()`).
- `current`: it holds the rows of its last run, and nothing it depends on has changed (also
  when the job's last run kept it without running it again; a function pod's details then
  count those rows as held).
- `stale`: something it depends on changed after its run (a source was bound again, a node
  above it was cleared); the next run computes it again.
- `failed`: its last run (the job's, or the node's own `run()`) had rows whose function
  raised; select the node to see the first error of the job's last run.
- `loaded only`: filled by `job.run(load_only=True)`.
- `partial`: it ran, but a node above it had failed rows, so it holds the results of the
  rows that did not fail; the next run computes it again.
- `bound` or `unbound`, for a source slot.

A selected node also shows the row counts of the job's last run (`job.last_run`).

A source bound with a label (`DictSource(..., label="mice")`, `SpiralDBTableSource(...,
label="units")`) is shown in a job's diagram, in its node's preview, and in
`RestrictedAggregationWarning` by that label; the diagram's details (`source id`) and the
warning give its full source id. `explain()` and `trace()` name it by its id. Two sources with one
label, or a label that is another node's name, are shown as `label (part)`: a SpiralDB
table's dataset, else its project, else the source's name. A single node's preview shows the label
alone. This is display only: the slot
keeps its name, the one `job.nodes[...]` and `bind` take. In a diagram, a source without a label is shown
by its slot's name, as is every source of a `Pipeline` (which binds none) and of a loaded
job (a source's label is not saved).

The options:

- `direction="TB"` lays the graph out top to bottom instead of left to right.
- `collapse=True` folds the steps that only choose, rename or join columns (joins, column
  selections, drops and maps, among them the join and select a function pod adds for you)
  into the edge they lie on: the edge is dashed, and the node it leads to lists them. A step
  is folded by what its operator is, whatever label it was given.
- `max_nodes` (400 by default): a larger graph is shown as the text listing instead.

In a notebook that runs scripts, two checkboxes next to the zoom buttons switch the layout
in place: `vertical` (top to bottom, or left to right when unticked) and `collapse` (which
appears only when there is something to fold). `direction=` and `collapse=` set the layout
shown first, and the one shown where scripts do not run. A selected node stays selected
when it is in the new layout. The checkboxes appear for graphs of up to 100 nodes: a larger
diagram carries only the layout its arguments ask for, which keeps a notebook small.

An input that only decides which rows of another input pass (the right input of a
`SemiJoin`) is drawn as a dashed edge that enters the box from the side (from above or below
when the graph runs left to right); the data input enters as every other edge does. The node's
details give the tags the rows match on, and the text form lists such an input after the
others: `<- spikes; constrained by units`. `collapse=True` never hides it: folded steps on its
way are drawn dash-dotted.

In each node, the kind line under the name (kind, what it is, status) is wrapped onto
short lines, so a node is about as wide as its name.

Drawing a diagram never computes anything. Like `head()`, it reads only what is already
known: each node's columns (which Orcapod knows without computing) and the run state the job
holds in memory. It runs no function, reads no source and no database. It needs no Graphviz
and nothing from the network: the picture is part of the cell's output, so it stays in a saved
notebook and in an HTML export. Where a notebook does not run scripts (an untrusted notebook,
a preview on a website), the picture is still shown, without pan, zoom or selection; open
the **Nodes** table below the picture for each node's columns and status.
`job.diagram().save("pipeline.html")` writes it as a page that opens in any browser.

## Saving and loading

`job.save(path)` writes the graph, database locations and source settings to a JSON file.
For an access-key pair, Delta saves the access-key ID and omits the secret access key.
It also omits the other secret values listed in
[Delta storage options omitted on save](#delta-storage-options-omitted-on-save).
It saves all other values verbatim, including account names, client and tenant IDs,
usernames, credential-file paths, role ARNs, and AWS external IDs.
For PostgreSQL, the saved connection string says where to connect, never who the
reader is or how they prove it. When psycopg parses the connection string, the save
omits every reader-owned parameter and keeps the other settings:

- the secrets `password` (also a URI password, which psycopg returns as `password`),
  `sslpassword`, `oauth_client_secret`, `scram_client_key` and `scram_server_key`;
- the settings that choose or control a credential: `passfile`, `service`,
  `servicefile`, `sslcert`, `sslkey`, `sslcertmode`, `krbsrvname`, `gsslib`,
  `gssdelegation`, `oauth_issuer`, `oauth_client_id`, `oauth_scope` and
  `sslkeylogfile`.

Every other setting is saved, including `host`, `port`, `dbname`, `user`, `sslmode`,
`sslrootcert` and `require_auth`. If psycopg is unavailable, cannot parse the string,
or finds none of these parameters, the connection string is saved as given; a load
refuses a string it cannot parse (below). A source or connector you build in code
connects with your own string as given: the rule applies only to what is saved and
loaded. A user-written `PollingSource` implementer
is responsible for keeping credentials out of its `to_config()` return value.

**Known limitation (ITL-1708).** A credential embedded in a URL or path value is saved
as given. Pass credentials through the dedicated options or the environment.
Save a job backed by `DeltaTableDatabase("az://fixtures/data?sig=example")` to see
`?sig=example` in the saved `root_uri`.

`PipelineJob.load(path)` reads the job back, for example in a later Python session.
Load only trusted job and blueprint files because loading can import Python modules named
in the file, including when opening a job in read-only mode.
Supply omitted credentials again through the backend's environment or its usual
credential provider, such as a PostgreSQL password file. Supply a
database explicitly with `PipelineJob.load(path, database=...)` or
`PipelineJob.load(path, result_database=...)` when it needs explicit credentials or has
moved. When a reloaded S3 Delta database has a saved access-key ID and no matching secret
in its storage options, `list_table_paths()` raises `TableListingNotSupportedError` with
a missing-secret cause, so pass a database configured with both credential options to
`PipelineJob.load()`. For a connector database (SQLite, PostgreSQL, SpiralDB), always
pass the database built over your connector. If a source cannot be rebuilt, bind it after loading with
`job.bind(sources={...})`. Saving a loaded job writes the bound database's settings when
available and otherwise keeps the recorded settings, with the same credentials
omitted. A job loaded from a pipeline repository saves its recorded source settings
the same way, whether or not they could be rebuilt. A read-only view, and a job loaded from a
pipeline repository, never connect with a credential saved in the file where the loader
checks for one: the storage options of a Delta database (a cached
source's cache, or the job's own database and result database). A job loaded from a
repository leaves such a source, or such a database, unbound.

Every load (a full load, a read-only view, and a load from a pipeline repository)
refuses a saved PostgreSQL connection string that holds one of the reader-owned
parameters above, or that it cannot parse, before anything connects: a file Orcapod
saves never holds one, so such a string was written by hand or by an earlier version.
The source is left unbound (a read-only view reports it unavailable), with a
`SavedCredentialError` whose message names the parameters and never their values.
Remove them from the saved file, or bind your own source with
`job.bind(sources={...})`. The reader supplies credentials as libpq reads them: from
the environment (`PGPASSWORD`, `PGPASSFILE`, `PGSERVICE`, `PGSERVICEFILE`, `PGSSLCERT`,
`PGSSLKEY`, `PGSSLCERTMODE`, `PGKRBSRVNAME`, `PGGSSLIB`, `PGGSSDELEGATION`), or from
their own password file (`~/.pgpass`) and service file (`~/.pg_service.conf`). A job
saved over a service alone (`service=<name>`, with the host and database in the
service file) is saved without them, so its reader sets `PGSERVICE`. A read-only view never opens
a source's cache: it reads the wrapped source directly, so a source whose only saved
credential is in its cache's storage options stays available in the view. The reader
supplies credentials from their own environment or provider.

The file records each node's own Arrow types, so saving types
every node from its inputs' types, as previewing an empty job does, and costs what that
preview costs: a pipeline whose joins keep many system-tag columns saves as slowly as it
previews.

```python
job_a.save("bmi_job.json")

loaded = PipelineJob.load("bmi_job.json", database=database)
print(loaded.bmi.as_table().num_rows)  # not run in this process: empty
# 0
print(loaded.bmi.get_all_records().num_rows)
# 4
```

A full load imports the saved functions and rebuilds their pods. Load only jobs whose
function modules and database bindings you trust.

- Its nodes have not run in this process, so they are empty. `get_all_records()` and
  `as_source()` read what the database holds for the node: here the three rows of cohort A
  and the one of cohort B, because both cohorts were read through a source named `"mice"`.
- `loaded.run()` reuses stored results and computes missing results where the function
  is available. A function that cannot be restored issues `FunctionRestorationWarning`
  and can replay its stored results.
- `loaded.run(load_only=True)` fills the nodes with the stored results for the sources'
  current rows, computing nothing. An in-memory source such as `DictSource` is not saved
  with the job, so bind it first:

```python
loaded.bind(sources={"mice": mice(cohort_a)})
summary = loaded.run(load_only=True)
print(loaded.bmi.as_table().num_rows, summary.nodes["bmi"].not_stored)
# 3 0
```

The full rules (which sources are rebuilt from the file, operators, side effects, a
database that holds other rows than the file expects) are in
[Saving and loading a job](function-pods.md#saving-and-loading-a-job).

`Pipeline.save(path)` and `Pipeline.load(path)` save and load a blueprint.

The file lists each operator's inputs in the order they were given, so a loaded
`MergeJoin(left, right)` or `SemiJoin(left, right)` takes `left` first, as the live job did.
A file saved by an Orcapod older than this rule (before ITL-1417) cannot say which input
comes first, so loading it raises `ValueError` when it holds an operator over two or more
inputs that is not known to be commutative (`MergeJoin`, `SemiJoin`, or an operator that
cannot be rebuilt in this process); build the job from its code and save it again. A file
whose multi-input operators are all commutative (`Join`, `Rejoin`) loads as before.

### Delta storage options omitted on save

Delta matches these option names case-insensitively.

| Options | Names omitted |
| --- | --- |
| AWS | `aws_secret_access_key`, `aws_secret_access_key_dynamodb`, `aws_session_token`, `aws_session_token_dynamodb`, `aws_sse_customer_key_base64`, `aws_token` |
| Azure | `azure_client_secret`, `azure_fabric_session_token`, `azure_storage_access_key`, `azure_storage_account_key`, `azure_storage_client_secret`, `azure_storage_master_key`, `azure_storage_sas_key`, `azure_storage_sas_token`, `azure_storage_token` |
| Google Cloud | `google_bearer_token`, `google_service_account_key` |
| Databricks and Unity Catalog | `databricks_access_token`, `databricks_client_secret`, `databricks_token`, `unity_access_token`, `unity_client_secret` |
| Unprefixed names | `access_key`, `access_token`, `account_key`, `bearer_token`, `certificate_password`, `client_secret`, `fabric_session_token`, `master_key`, `sas_key`, `sas_token`, `secret_access_key`, `service_account_key`, `session_token`, `sse_customer_key_base64`, `token` |
| OpenDAL AWS and S3 options | `opendal.aws_secret_access_key`, `opendal.aws_session_token`, `opendal.aws_sse_customer_key_base64`, `opendal.aws_token`, `opendal.server_side_encryption_customer_key` |
| OpenDAL Azure options | `opendal.azure_storage_access_key`, `opendal.azure_storage_account_key`, `opendal.azure_storage_master_key`, `opendal.azure_storage_sas_key`, `opendal.azure_storage_sas_token` |
| OpenDAL Google Cloud and TOS options | `opendal.google_service_account_key`, `opendal.tos_secret_access_key`, `opendal.tos_security_token`, `opendal.volcengine_secret_access_key`, `opendal.volcengine_session_token` |
| Other OpenDAL names | `opendal.access_key`, `opendal.access_key_secret`, `opendal.account_key`, `opendal.application_key`, `opendal.client_secret`, `opendal.credential`, `opendal.delegation`, `opendal.encryption_key`, `opendal.master_key`, `opendal.password`, `opendal.sas_key`, `opendal.sas_token`, `opendal.secret_access_key`, `opendal.secret_key`, `opendal.security_token`, `opendal.service_account_key`, `opendal.session_token`, `opendal.temp_url_key`, `opendal.token` |

## Publishing jobs to a repository

`PipelineRepository` stores saved jobs in a database so you can list them by
name and load them later. The repository holds the same saved text as
`PipelineJob.save`. For persisted node results, the loaded job uses its saved
database bindings or the overrides you pass to `load`.
The saved job keeps the configuration of each in-memory source without its data,
so bind those sources again with `job.bind(sources=...)` before running the loaded job
with `load_only=True`.
For a source derived from another job's stored results, rebind it with the
upstream job's `node.as_source()`.

```python
from orcapod import PipelineRepository

repository_database = InMemoryArrowDatabase()
repository = PipelineRepository(repository_database)
publication = repository.publish(
    job, name=("examples", "daily"), description="Daily BMI calculation"
)

reader = PipelineRepository(repository_database)
entries = reader.list_pipelines(prefix=("examples", "daily"))
print([(entry.name, entry.version) for entry in entries])
# [(('examples', 'daily'), 1)]
print(entries[0].source_slots, entries[0].function_nodes)
# ('mice',) ('bmi',)

published_job = reader.load(publication.name, ver=publication.version, database=database)
rows = published_job.bmi.as_source().as_table().sort_by("subject_id")
print(rows["subject_id"].to_pylist())
# ['mouse_02', 'mouse_03', 'mouse_11']

published_sources = reader.load(
    publication.name, ver=publication.version, read_only=True, database=database
)
rows = published_sources.bmi.as_table().sort_by("subject_id")
print(rows["subject_id"].to_pylist())
# ['mouse_02', 'mouse_03', 'mouse_11']
```

The repository name defaults to the job's pipeline name. Supply `name` to
publish the same saved job under another name. The loaded job keeps its
original pipeline name. Publish a changed job under the same repository name
to create the next version. If the job's saved document matches the latest
publication's, `publish` returns that publication with its original metadata.
Each publication stores a document hash (`pipeline_document_v1`) beside its job
hash, so this comparison reads no saved job. The document hash covers the saved
job except the Orcapod package versions, the run's `run_id`, `status`,
`unbound_sources` and `expected_rows`, and the order of the blueprint edges.
The repository's table layout is `prdb_v2`. The first read of a repository
reports a table of an earlier layout (`prdb_v1`, written by a release
candidate) and never reads it: publish those jobs again, and note that their
versions start again at 1. A database that cannot list its tables gives a
warning instead, and the read goes on.
Use `list_versions(name)` for the history and `load(name, ver=...)` for a
specific version. Omitting `ver` loads the latest version.
`publication(name, ver=...)` reads the record of one publication (the latest
when `ver` is omitted) and raises `KeyError` when there is none.

A job keeps the record of its publication in `job.publication`: the record
`publish` returned, or the record of the publication `load` read, for a full
load and a `read_only=True` view alike. Publishing again replaces it. It
records that event only: a job changed after it was published or loaded keeps
the record until it is published again. A new job, a job saved to or loaded
from a file, and a job a template was added to have `None`. A publication
whose record cannot be read still loads, with `None` and a logged warning.
If a node is labeled `publication`, use `job.nodes["publication"]` to reach it,
or `view.nodes["publication"]` to read its stored results from a read-only view.

```python
print(job.publication == publication)
# True
print(reader.publication(publication.name) == publication)
# True
print(published_job.publication == publication, published_sources.publication == publication)
# True True
print(loaded.publication)
# None
```
`job.to_json()` returns the JSON document `job.save(path)` writes. To check a
document before it is stored or loaded, give `publish` or `load` a `validator`: a
function called with the exact JSON document, before anything is written (by
`publish`, the document it is about to store) or rebuilt (by `load`, the stored
document, before any source or database is opened). Whatever it raises stops the
call and reaches you unchanged; what it returns is ignored. The document it saw is
the one stored or loaded, so a change to the job made after the check changes
nothing stored.

```python
import json

checked = []


def check(document: str) -> None:
    saved = json.loads(document)
    if "bmi" not in {node["label"] for node in saved["pipeline"]["nodes"].values()}:
        raise ValueError("this job has no bmi step")
    checked.append(document)


checked_job = reader.load(publication.name, database=database, validator=check)
print(len(checked), checked_job.publication == publication)
# 1 True


def refuse(document: str) -> None:
    raise ValueError("not reviewed yet")


try:
    reader.load(publication.name, database=database, validator=refuse)
except ValueError as error:
    print(error)
# not reviewed yet
```

A change confined to the run ID, status, unbound-source list, or advisory row
counts keeps the same version. So does a change of restriction: by default
`publish` saves each source without its run restriction (a `where()` subset, a
`limit=`), since a restriction is in no identity, so a team that runs one pipeline
over several key subsets and publishes after each run gets one version, and a
loaded publication reads the unrestricted sources. Pass `keep_restrictions=True`
to publish the restricted form (a version of its own when its restrictions differ
from the latest publication's). A restriction that defines its source
(`SpiralDBTableSource(..., source_id=..., restriction_defines_source=True)`, see
[Sources](sources.md#a-restriction-that-defines-a-source)) is always kept: only the
restrictions added on top of it are left out. Changes to input rows that leave the saved job's
identities unchanged also keep the same version. Any other change to the saved
document, such as a node label or a database binding, creates a new version.

A publication's job hash (`pipeline_identity_v1`) says what the pipeline
computes from which sources. The database bindings (the job database and the
result database) are not part of it: they are compared for deduplication,
through the document hash, so publishing the same pipeline with other database
bindings creates a new version with the same job hash. The job hash is built
from the identity chains of every compiled node of the job: each node's content
hash, pipeline hash and node hash, in no order. A source node enters with the
content hash of its bound source; when a loaded job cannot rebuild a source
(such as an in-memory one), its saved binding's content hash stands in, so the
loaded job keeps the job hash it was saved with. A slot that is not bound
(never bound, or unbound by setting the slot's `bound_source` to `None`, which
discards its saved binding) enters with no content hash, and so does every node
it feeds: they enter with their pipeline hash and, where it is defined, their
node hash only. The bound nodes above such a node still enter with theirs, so binding another source to a bound
slot changes the job hash even when the pipeline's last step reads an unbound
slot. Node labels, the
pipeline name, the description, the author, database bindings and run state do
not enter it, so two versions that differ only in a label or a database binding
share one job hash. Any change to a node's
content, pipeline or node identity changes it.

`list_pipelines(prefix=("measurements",))` matches whole leading name components.
A string such as `"bmi"` is equivalent to the one-component tuple `("bmi",)`.
Listings include the source slot names, function node labels, version, UTC publication
time, `pipeline_identity_v1` job hash, author, and optional description. Set `author`
explicitly or let it default to the PostgreSQL session user or authenticated SpiralDB principal.
When the backend cannot report an identity, the default is `None`.

### Publishing from several places at once

Several publishers can publish under the same name at the same time, on threads
or in separate processes. Each opens its own `PipelineRepository` on the shared store.

- When all publishers submit the same job definition, they get the same publication.
- When each publisher submits a different definition, each gets its own version
  after any required retry. Versions are numbered without a gap.
- No successful publication is lost and each version has one stored row.
- A publisher that loses the race for a version either receives the stored
  publication, when it holds the same definition, or gets
  `PipelinePublicationConflictError`. Publishing again uses the current history.

Identical publishes reuse the latest matching publication when it is still the
latest version. Interleaving different definitions can create a new version of a
previously published definition, just as publishing an older definition again does
when publishing sequentially.

Within one process, the repository serializes each write and its committed readback.

These guarantees hold for Delta Lake (`DeltaTableDatabase`), SQLite and PostgreSQL
repositories. On a SpiralDB repository
(`SpiralDBKeyedConnector(..., writable=True)`), it holds across processes only
when every publisher's connector uses one shared `WriteLock` (see
[the SpiralDB keyed database](spiraldb-keyed-database.md#optional-write-lock)).
Without a shared write lock, SpiralDB keeps the last write of a version. Two
publishers in separate processes can then both be told they published the same
version while only one publication is stored, with no error. In that case,
publish to a SpiralDB repository from one process at a time.

Publishing writes only the repository's own table: no pipeline or result rows.

When two publishers choose the same version, `publish` checks the committed row
whether the duplicate is detected during the add or at commit. A matching job hash
and document hash return the stored publication with its original metadata,
including when the saved run IDs differ. Anything else raises
`PipelinePublicationConflictError`.
If a flush fails before committing, retry the same publication on the same
repository instance to reuse its original saved text and publication metadata.
If readback fails and a newer job has a different hash, the retry can
still return the originally attempted version if its committed job hash and
document hash both match. When the add is refused and readback fails, the repository keeps
the attempted version for verification. If the retry finds no matching
publication, it uses an earlier accepted candidate if one exists. Otherwise,
it publishes using the new call's saved state, author, description, and
timestamp.

List and load use read-only operations on committed entries in the repository's
own storage. For SpiralDB, a viewer opens the repository with
`SpiralDBKeyedConnector(..., writable=True)` to select the keyed table format
(ITL-1961, ITL-1962).

Load only publications from publishers you would trust to give you a saved job
file. As with `PipelineJob.load`, loading a publication reconstructs its saved
database bindings under the reader's authority. When reopening the job's
`database` or `result_database` binding from a saved local Delta configuration,
the root directory must already exist. If the directory is missing, loading logs a
warning and leaves that binding unresolved.

By default, a repository load attempts to import saved function modules, just as
`PipelineJob.load` does. Stored function results remain readable through their
stored views when the original modules are missing. Use `load_only=True` when
running the loaded job to replay stored results and skip misses. Use
`published_job.sources[slot_name]` for the configured source.

Pass `read_only=True` with either the latest or a pinned version to get a
provisional `SourceOnlyPipelineJob` that reads sources and function results together
in `published_sources.nodes` without importing function modules. A publication holds
each source's configuration as its `to_config()` writes it (without its run restriction, as above), so source implementations must keep
secrets and rows out of that configuration. The read-only view opens a source under the
reader's own access and bypasses source caches when you look up its slot. Listing the
available readers or unavailable entries checks every slot. Reading stored function
results opens no configured sources. A source that cannot be rebuilt, such as an
in-memory source, has a reason in `published_sources.unavailable`. Operators appear in
the read-only view's graph for lineage, with their results reported as unavailable. A
full repository load (`read_only=False`) restores operators and source caches as
loading the saved job file does.
To read function results from a saved separate result database, pass
`result_database=` or load from a keyed SpiralDB
repository whose database matches the saved result binding.

### Publish an operator view that readers can extend

Use a separate job to publish the operators readers can build on. In the view
job, use `node.as_source()` on the producer's function nodes to read stored
results. The view needs only those sources and reconstructable operators.

```python
@function_pod(output_keys="mass")
def measure_mass(weight: float) -> float:
    return weight

with job:
    measure_mass.pod(job.sources["mice"], label="mass")
job.run()
producer = repository.publish(job, name="view_inputs")

view_job = PipelineJob("bmi_view", database=database)
with view_job:
    metrics = job.bmi.as_source().map_data(bmi="metric", label="metrics")
    metrics.map_data(metric="reading", label="readings")
    job.mass.as_source().map_data(mass="grams", label="weights")
view_job.run()
view_publication = repository.publish(view_job)
```

Load the view with the default `read_only=False`. A job-backed source's saved
binding records its identity and needs the reader to reopen the origin job.
Restore both bindings by slot name from the same producer version. Use the restored
operator nodes inside `with loaded_view:` and then run or save the extended job.

```python
inputs = reader.load(producer.name, ver=producer.version, read_only=True, database=database)
loaded_view = reader.load(view_publication.name, ver=view_publication.version, database=database)
loaded_view.bind(sources={"bmi": inputs.nodes["bmi"], "mass": inputs.nodes["mass"]})
with loaded_view:
    loaded_view.metrics.map_data(metric="bmi_metric", label="display")
    loaded_view.readings.map_data(reading="bmi_reading", label="export")
    loaded_view.weights.map_data(grams="weight_g", label="mass_display")
loaded_view.run()
print(sorted(loaded_view.nodes))
# ['bmi', 'display', 'export', 'mass', 'mass_display', 'metrics', 'readings', 'weights']
```

A stored-result source takes its slot name from the origin node's label.
Two sources that would take the same slot name raise
`SourceSlotNameCollisionError`. Pass a distinct `source_id=` to one of the
producer's `as_source()` calls and use that name when restoring the binding.
Previously saved jobs keep their recorded slot names.

Use the same loaded view to extend its operator steps. A separate
`PipelineJob` can start from stored function results via `node.as_source()`.
Operator outputs are outside this published-view workflow.

An operator job saved with directly captured root sources lists their slot names
in `recording.direct_source_slots`. This field lets a loaded job reuse those
sources through `job.sources` when adding branches. A source captured directly
and one bound to a same-name slot declaration can have identical saved schemas
and bindings. Jobs with no directly captured root sources omit the field. For a
job saved without this field, build new branches from its loaded nodes.

### Using a publication as a pipeline job template

A pipeline job template carries the published job's steps and source assignments.
Add it to a `PipelineJob` with your own name and database, then run the job.
An imported function pod computes into your job's storage. View steps such as
`Explode` and `Join` carry their definitions and run over the assigned inputs.

```python
from orcapod.operators import Join
from orcapod.sources import CSVSource

with TemporaryDirectory() as directory:
    measurements = Path(directory) / "measurements.csv"
    measurements.write_text("subject_id,session,weight,length\nmouse_01,1,25.0,9.5\n")
    cohorts = Path(directory) / "cohorts.csv"
    cohorts.write_text("session,subject_id,cohort,site\n1,mouse_01,A,north\n")
    tags = ["subject_id", "session"]
    measured = CSVSource(str(measurements), tag_columns=tags, tag_only_columns=True)
    assigned = CSVSource(str(cohorts), tag_columns=tags, tag_only_columns=True)
    original = PipelineJob(name="reference-measurements", database=database)
    with original:
        Join()(measured, assigned, label="measurements")
    template = repository.publish(original, name=("examples", "measurements-template"))

    job_from_template = PipelineJob(name="my-bmi-run", database=InMemoryArrowDatabase())
    with job_from_template:
        compute_bmi.pod(mice(cohort_a), label="measurements")
    labels = job_from_template.add_from_template(reader, template.name, ver=template.version)
    job_from_template.run()
    print(labels["measurements"])
    # measurements_2
    print(job_from_template.nodes[labels["measurements"]].as_table()["cohort"].to_pylist())
    # ['A']
```

Omit `ver` to use the latest publication. For a file written by `PipelineJob.save`,
pass the path directly as `job_from_template.add_from_template(path)`.
Choose output storage that is separate from the original job's database scopes.
The method returns a mapping from every template node's label to its label in your
job. Steps with the same node hash and saved definition are reused. Incompatible
definitions with one node hash raise an error identifying the differing settings.
A new step whose label is already in use gets the first available numeric suffix
beginning with `_2`. You can add more steps with `with job_from_template:`, save the
job, or publish it under its new name.

A template slot reuses an existing slot with the same name, source content hash,
and saved source configuration. Conflicting slots are reported together before the
template is added, including conflicts between assignments whose sources are
unavailable. Assignments with the same source ID must agree on known record key
columns. When you save a job with a template, each unbound slot keeps its source
configuration. Distinct named slots can share a source object with the same saved
configuration. If you previously captured the source directly, declare it as a
named slot in your job before adding a template that needs it under a different
slot name. If you compile the job with an unbound slot and bind it later, additive
capture from that job can be refused. Both limits also apply to template slots
(ITL-1559).

The loader imports the saved function modules and opens input sources under your
authority. A function pod runs the installed implementation, which may have changed
since publication. Check `job_from_template.unbound_sources` for sources the loader
could not reconstruct, and provide compatible inputs with `bind(sources=...)`.
Branches with unbound inputs wait for their sources while independent branches can run.
A source created with `node.as_source()` can reconnect to an upstream job's stored
results when its saved configuration includes that location and the reader can open it.
For a blueprint with only declared source slots, use `PipelineJob.from_pipeline`
with explicit source bindings.

## How it connects to other concepts

- A job records applications of [Function Pods](function-pods.md) and
  [Operators](operators.md) to [Streams](streams.md), starting from [Sources](sources.md).
- What is reused and what is recomputed follows from [Identity & Hashing](identity.md).
- Files as pipeline inputs and outputs are covered in [File and Path Types](file-types.md).
