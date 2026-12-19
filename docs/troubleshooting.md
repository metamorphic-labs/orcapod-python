# Troubleshooting

Symptoms a newcomer is likely to meet, each with its cause and what to do. The first sections
list messages; [Problems that give no error](#problems-that-give-no-error) lists the ones that
produce **no** message, which cost the most time.

If your problem is not here, print `stream.keys()` and `stream.output_schema()` for the
stream involved. Most problems come down to a column that is not where, or what, you think
it is.

## Errors when building a pipeline

These are raised at the line that makes the mistake, before any data is processed.

### `TypeError: Condition has no truth value`

**Cause.** A comparison built from `col()` describes which rows to keep. Python
asks for a single Boolean in a chained comparison such as `1 <= col("t") <= 5`, in
`and`, `or` and `not`, and in `if condition` or `bool(condition)`.

**Fix.** Use `stream.filter(col("t").between(1, 5))` for an inclusive range or
`stream.filter(col("t") >= 1, col("t") <= 5)` for separate comparisons. To combine
comparisons explicitly, parenthesize each and use `&`, `|` or `~`. For a source's
`where()`, pass separate equality keywords. To check whether a condition has any
requirements, use `condition.is_empty`.

### `ValueError: tag_columns not found in table: {...}. Available columns: [...]`

**Cause.** A name in `tag_columns` is not a column of the data.

**Fix.** Compare with the "Available columns" list in the message. Usually a typo.

### `ValueError: Table is empty: the input has no columns, so its tag and data columns cannot be found.`

**Cause.** The source was given **no rows**, for example `DictSource(data=[], ...)`. Without
rows there are no columns to find.

**Fix.** Check that your data is not empty. To build a source with no rows on purpose, give
it an explicit schema (for example `data_schema=` on `DictSource`).

### `ValueError: No data columns found in the table. At least one data column is required.`

**Cause.** Every column was named as a tag.

**Fix.** Leave at least one column out of `tag_columns`. A stream needs something to carry.

### `InputValidationError: dictionary-encoded columns are not currently supported in Orcapod: - tag column '...' has type dictionary<...> (decoded: ...)`

**Cause.** A column, tag or data, is dictionary-encoded, or holds a dictionary inside it (for
example a list of dictionary values). This comes from an Arrow table built with
`dictionary_encode()`, a pandas `Categorical` of strings, or a polars `Categorical` or `Enum`.
Orcapod does not support such columns yet; the message names every one, with its role and the
type it decodes to.

**Fix.** Decode the column before building the source.

With pyarrow, keep the field's name, nullability and metadata, and keep the table that
`set_column` returns:

- Take the field: `field = table.schema.field(name)`.
- Take the decoded type: `decoded = field.type.value_type`. For a column that holds a
  dictionary inside it (a struct with a dictionary field, a list of dictionary values), use
  the decoded type the message gives instead, for example
  `pa.struct([("k", pa.string()), ("n", pa.int64())])`.
- Replace the column:
  `table = table.set_column(table.schema.get_field_index(name), field.with_type(decoded), table[name].cast(decoded))`.

Three kinds of column cannot be cast to their decoded type at once, so they need a step
first (each recipe is tested in `tests/test_core/sources/test_dictionary_columns_refused.py`):

- A dictionary whose values hold a dictionary: decode the top level of each chunk first,
  `pa.chunked_array([chunk.dictionary_decode() for chunk in column.chunks]).cast(decoded)`.
- A list view: cast it to a large list of the decoded items,
  `column.cast(pa.large_list(<decoded item type>))` (a source or stream refuses list views
  whatever they hold).
- A run-end-encoded column: cast its values, then expand its runs, chunk by chunk:
  `pc.run_end_decode(pa.RunEndEncodedArray.from_arrays(chunk.run_ends, chunk.values.cast(<decoded value type>)))`.

With polars, keep the frame `with_columns` returns:
`df = df.with_columns(pl.col(name).cast(pl.String))`. Or keep the data frame as a value in a cell:
a pandas or polars `DataFrame` stored whole in one column is a library value, not a dictionary
column. See [Arrow types of a source](concepts/sources.md#arrow-types-of-a-source).

### `ValueError: Parameter 'x' has no type annotation and is not specified in input_types.`

**Cause.** A function passed to `@function_pod` has a parameter without a type annotation.
Orcapod builds the function's input schema from the annotations.

**Fix.** Annotate every parameter and the return value: `def f(x: int) -> float:`.
Built-in functions have no annotations; wrap them in a small function of your own.

### `ValueError: Type for return item '...' is not specified in output_types and has no type annotation in function signature.`

**Cause.** The function has no return annotation.

**Fix.** Add one: `-> float`, or `-> tuple[float, bool]` for several outputs.

### `ValueError: Multiple return keys were specified but return type annotation <class 'float'> is not a sequence type (list, tuple, Collection).`

**Cause.** `output_keys` is a list of several names, but the function is annotated as
returning a single value.

**Fix.** Return a tuple and annotate it: `-> tuple[float, bool]`. If you get
`ValueError: Values returned by function must be sequence-like if multiple output keys are
specified` when the function runs, the annotation says tuple but the function returned one
value.

### `ValueError: Incoming data schema Schema({...}) is not compatible with expected input schema Schema({...}): ...`

**Cause.** The data columns of the stream do not fit the parameters of the function. The
first schema is what the stream offers; the second is what the function takes. The end of
the message names the first offending column:

- `required parameter 'm' has no matching column`: the stream has no column for a
  parameter that has no default.
- `column 'n' has type int, the function expects float`: a column has a different type.
  A common case is `int | None` where the function says `int`: a source built from a
  `pa.table(...)` without a schema has nullable columns.
- `column 'q' is not a parameter of the function`: the stream has a column the function
  does not take. `pod(stream)` drops such columns for you (it adds a `SelectDataColumns`
  step), so you see this only from `pod.process(stream)`, from `pod(stream, strict_columns=True)`,
  or when **no** column of the stream is a parameter.

**Fix.** For a missing column, rename with `stream.map_data({"old": "new"})`. For a type
mismatch, change the annotation to the column's type (`n: int | None`), or narrow a nullable
column with [`DropNulls`](concepts/operators.md#dropnulls), which drops the null rows.

### `InputValidationError: Input streams are not compatible: Datas should not have overlapping keys ...`

**Cause.** `join` was given streams that both have a data column of the same name.

**Fix.** Drop the column from one side, rename one side (`map_data({"n": "n_left"})`), or
use `MergeJoin` if the two columns are measurements of the same thing and should be merged
into a list.

### `InputValidationError: GroupBy: [...] are not tag columns of the input stream.`

**Cause.** `group_by` was given a data column or an unknown name. Only tag columns can be
grouping keys.

**Fix.** Group by tags. If the column you want to group by is data, it should have been a
tag: name it in `tag_columns` when you create the source. If the message says the columns
are *list-valued tag columns*, the stream came from `batch`; group before batching.

### `ValueError: Cannot hash the Polars expression '...' for an Orcapod identity`

**Cause.** A `polars_filter` predicate (`polars_filter` is not recommended, see the fix) calls a Python function (`map_elements`,
`map_batches`) or uses another expression Orcapod cannot identify. The message lists what it
can. Ordinary comparisons such as `pl.col("x") > 1` work everywhere.

**Fix.** Use `filter` (`stream.filter(column=value)`, `stream.filter(col("x") > 1)`), which
takes equalities, comparisons, `is_in`, `between` and null tests and needs no Polars
expression, or compute a boolean column in a function pod and filter on it. See
[Filter](concepts/operators.md#filter). `polars_filter` is not recommended: it can change
the values it passes through, and warns every time one is built; see the warning in
[PolarsFilter](concepts/operators.md#polarsfilter).

### `AttributeError: 'PipelineJob' has no attribute 'show_graph'. Available node labels: [...]`

**Cause.** `show_graph()` (and `render_graph()`, the Graphviz renderer) was removed,
with Orcapod's dependencies on Graphviz and matplotlib. A `Pipeline` gives the same error,
naming `'Pipeline'`.

**Fix.** Show `job` (or `job.diagram()`) at the end of a notebook cell, `print(job.diagram())`
for a text listing, or `job.diagram().save("pipeline.html")` for a page; the same works for a
`Pipeline`. See [Seeing the graph](concepts/pipeline-job.md#seeing-the-graph).

### `FileNotFoundError: File: path does not exist: ...` / `IsADirectoryError: File: path is a directory: ...`

**Cause.** `op.File(path)` checks the path when it is created.

**Fix.** Correct the path, or use `op.Directory` for a folder.

## Errors when running a job

### An async function pod uses too much memory

Lower the pod's `max_concurrency` if several simultaneous calls hold more memory than the
run can spare. For example, use `PodConfig(max_concurrency=1)` to allow one call at a time
for that pod. See [Limiting in-flight calls](concepts/function-pods.md#limiting-in-flight-calls).

### `ValueError: PipelineJob.run() requires a database.`

**Cause.** The job was created without `database=`.

**Fix.** `PipelineJob(name=..., database=InMemoryArrowDatabase())`, or
`job.bind(database=...)` before `run()`.

### `RuntimeError: Cannot run job '...': it was interrupted while ..., so its graph, bindings or databases may be partly changed.`

**Cause.** An operation that changes the job (`job.bind(...)`, `job.compile()` or the
compile on leaving a `with job:` block, a slot's `bound_source` setter,
`set_ephemeral_database` on the job or one of its function nodes, `add_from_template`,
recording a step) was stopped midway, by a
`KeyboardInterrupt` or another exception. The job may be partly changed, so it refuses
every operation: binds, compiles, recording, runs of every kind, `save()` and
`publish()`. Reading its slots or nodes is refused the same way (`Cannot read a node of
job ...`), also from another job whose source is one of its nodes' `stored_source()`, and so
are a node's own settings and attachments (`Cannot change a node of job ...`) and every
other public method of the job or its nodes, except the ones that read no data and change
nothing (schemas, keys, labels, identity hashes, `is_runnable`). A call refused by its own
checks changes nothing and leaves the job usable.

**Fix.** Rebuild the job: `PipelineJob.load(...)` from its saved file, or run the script
that built it again. Stored results are unaffected, so the rebuilt job reuses them.

### `RowFailuresWarning: N of M rows failed in node '...' (first error: ...)`

**Cause.** A function raised for some rows. By default a job skips a failing row and carries
on; `run()` does not raise. Steps downstream compute on the rows that are left, so the
results have fewer rows than you expect. The run summary that `job.run()` returns says the
same (`Run of job '...': 1 row failed.`).

**Fix.** The message says how to see the full traceback:
`job.last_run.print_traceback("label")`. While developing, run with
`job.run(orchestrator=SyncPipelineOrchestrator(error_policy="fail_fast"))` (from
`orcapod.pipeline`) so that the first failure stops the run and raises. See the tutorial
[Handling errors](tutorial/handling-errors.md).

### `ObserverEventsLostWarning: Observer events were not recorded in this run: ...`

**Cause.** A `StatusObserver` or `LoggingObserver` could not encode an event row or write
it to its database. The run continues with its usual results and incomplete status or
log records. The warning is issued once, at the end of the run, and gives, per observer
kind, how many events were lost and the first error.

**Fix.** Check the first error in the message and the traceback in the
`orcapod.pipeline` logs. The counts are in `job.last_run.lost_observer_events`. For a
write error, use a database that accepts the observer's rows, such as in-memory or Delta.
For an encoding error, correct the reported value before it is used in another event.
These changes apply to future writes. A later `job.run()` can reuse work from the
completed run and may never emit replacement events for the missing records.

### `TypeError: ...() got an unexpected keyword argument 'ctx'` from a `sink_pod`

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

**Cause.** A function decorated with `@sink_pod`, `@tap_pod` or `@side_effect_pod` must
accept the invocation context as a parameter named `ctx`. It is checked when the job runs,
not when the function is decorated. This is a known defect.

**Fix.** Add a `ctx` parameter: `def show(ctx, n: int) -> None:`. It receives an
`InvocationContext` (`from orcapod import InvocationContext`); ignore it if you do not need
it.

### `RuntimeError: Cannot compute missing results for read-only nodes`

**Cause.** The loaded job could not restore the named function, and a node has an input
without a stored result. `FunctionRestorationWarning` reports the reason at load time.

**Fix.** To read the stored results, use `loaded.nodes[label].stored_source()`, or
`loaded.run(load_only=True)` to fill the nodes from the database (bind in-memory sources
first). To compute missing results, make the named module and function importable and reload.

### `InputValidationError: Delta refused the commit to table ...`

**Symptom.** A flush, or a job's commit (`OrcapodDatabaseWriteError` with this error as
its cause), fails with `Delta refused the commit to table '...': <Delta's reason>. The N
rows queued for it were not written and are no longer queued`. `UnstorableColumnError`
saying that Delta reports a name as equal to another's under its case folding is the same
kind of failure.

**Cause.** A `DeltaTableDatabase` refuses only what it can tell for certain when rows are
added (names that differ only in case, a stored table deltalake cannot read because two of
its names differ only in case, another logical type over a stored logical column).
Everything else is decided by deltalake when it commits. Four kinds of refusal, which
deltalake makes for the rows themselves, are raised once: a changed field metadata,
which deltalake 1.5 and later refuses (a struct with a recorded type gaining a field, a
list's items becoming nullable); two names equal under Delta's case folding; a type
DataFusion cannot insert or cast into the stored one; and a row Delta finds invalid (a
null in a non-nullable column, a failed CHECK constraint). The rows are dropped from the
queue so that the next flush is not refused for them again; other tables of the same flush
still commit. A CHECK constraint whose verdict changes by chance might have accepted them
later; Orcapod writes no CHECK constraint. Any other failure keeps its rows queued, and the next flush tries them
again, as before: a storage error, a constraint whose evaluation itself fails, a stored
table unreadable for another reason.

**Fix.** Read Delta's reason, correct the rows (or their declared types) and add them
again. In a job, running it again computes the same rows and is refused again until
then, except by a CHECK constraint whose verdict changes by chance. [Data types per database](reference/database-types.md) lists what each database stores.

## Problems that give no error

### I edited my function and the results did not change

**Cause.** Stored results are looked up by the function's name, its output schema and its
**major** version, not by its source code. Editing the body changes none of these, so the
old results are returned.

**Fix.** Bump the major version: `@function_pod(output_keys="x", version="v1.0")`. The
default is `"v0.0"`, and a minor bump (`"v0.1"`) is not enough. Renaming the function also
works. See the tutorial, [Part 6](tutorial/06-reruns-and-caching.md).

### Numeric pods slow down when run in parallel

A numerical library can use multiple native threads for one pod invocation. When many
invocations run together, those threads can compete for the same CPUs. For pods that use
OpenBLAS or MKL on Ray workers, pass `RayExecutor(native_threads_per_worker=1)` as the
function pod's `executor`. Use a positive integer to adjust the per-worker limit.
`num_cpus` continues to control Ray's scheduling request independently.

The setting supplies `OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `MKL_NUM_THREADS`,
`BLIS_NUM_THREADS`, `VECLIB_MAXIMUM_THREADS`, and `NUMEXPR_NUM_THREADS` to the Ray workers
when they start. It overrides those names for this executor's tasks and preserves other
settings from the Ray job's runtime environment. It also works when Ray is already
initialized. With the default of `None`, Ray uses its usual environment.

Local pods and the async orchestrator's thread pool share the driver's native thread
pools. Set the variables for the libraries you use before launching the driver. For
example, to set a limit of one thread for OpenMP, OpenBLAS, and MKL, run
`OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 uv run python my_pipeline.py`.
To reduce how many calls an async pod starts at once, set `PodConfig(max_concurrency=2)`.

### A job with `RayExecutor` hangs and its tasks never start

**Symptom.** With Ray 2.54 or later, a script started with `uv run` hangs on its first function
call through `RayExecutor`. No task ever runs and no error is raised. The Ray log (the raylet
output in the terminal) shows a failed build, ending with
`setuptools-scm was unable to detect version for .../working_dir_files/...`.

**Cause.** When the driver is started with `uv run`, Ray starts its workers through `uv run`
too: it uploads the working directory and installs the project there. Since Ray 2.54 the upload
leaves `.git` out. A project whose version comes from version control (hatch-vcs or
setuptools-scm, as an Orcapod source checkout's does) then cannot be installed on the workers,
so the workers never start. A driver started with `python`, or a project with a fixed version,
is not affected.

**Fix.** Turn off Ray's `uv run` propagation for the run:

```
RAY_ENABLE_UV_RUN_RUNTIME_ENV=0 uv run python my_pipeline.py
```

or start the driver with the environment's Python (`.venv/bin/python my_pipeline.py`). Ray then
sends neither the project nor `uv run` to the workers. On a local cluster the workers use the
driver's environment, as they did anyway. On a remote cluster (`RayExecutor(ray_address=...)`)
they use what is installed on the cluster, or the `runtime_env` given to `RayExecutor`: Orcapod
and what the pipeline imports must be there.
`RayExecutor` raising instead of hanging is ITL-1213.

### A node's table is empty

**Cause.** A job node shows the results of its current run, and it has none yet:

- The job has not been run in this session. Before `job.run()`, a function node reads
  empty, even when the database holds results from an earlier run. A preview of the node
  (`node.head()`, or the node shown in a notebook) says `not run`.
- The job was read with `PipelineJob.load()`. A loaded job's nodes read empty until
  `loaded.run(load_only=True)`.
- A source of the job is not bound. `job.unbound_sources` lists such sources; the nodes
  below them do not run.

**Fix.** Call `job.run()`, then read `job.nodes[label]`. To see everything the database
holds for a node, whatever run it came from, use `job.nodes[label].stored_source()`.

### After an upgrade, a job's stored rows are not found (`pdb_v2`, `odb_v3`)

**Cause.** Every function node's pipeline row and every operator cache row now stores the
node hash of the node that wrote it (`__node_hash`), so that two jobs that bind the same
sources under other slot names keep their rows apart. The tables moved to new layouts:
`pdb_v2` to `pdb_v3` for pipeline tables, and `odb_v3` to `odb_v4` for operator caches.
A table at the earlier layout is never read as current. A loaded job's stored view,
`get_all_records()` and `as_source()` then find nothing, and a run reports the earlier
tables it found. Result tables (`rdb_v1`) did not move.

**Fix.** Either of these works:

- **Run the job again.** A run rebuilds its pipeline rows from the stored results and
  calls no function: every result is found by its input hash. An operator node with a
  cache (`CacheMode.LOG` or `REPLAY`) stores its rows again when it runs.
- **Migrate the stored rows** without running anything, from the saved jobs. Give every
  job that shares the database:

  ```bash
  orcapod migrate-node-hash job_a.json job_b.json --dry-run   # list tables and row counts
  orcapod migrate-node-hash job_a.json job_b.json             # write, then verify
  ```

  From Python, `migrate_node_hash_layout(paths, database=None, dry_run=False)` in
  `orcapod.pipeline.node_hash_migration` does the same and returns the report. A node's
  node hash cannot be read from its rows: it comes from the job's structure and slot
  names, so the assistant loads each saved job. For each function and operator node, it
  finds the earlier table at the node's path by listing the database under the node's
  name, takes the rows that hold the node's saved run content hash and can be traced to
  the job, and writes them with the node hash into the current table. Every stored
  value is carried bit for bit: tags, data, source-info tokens, entry ids, instance ids,
  result ids, recording times and flags. Only the row key is computed again, because
  the node hash is part of it: the record id (`__pipeline_record_id`) of a pipeline
  row, and the `_record_hash` of an operator cache row. The assistant reads every
  written row back from committed storage and checks it, floats bit for bit at every
  depth.

  The migration is **best effort**. The earlier layout did not record which job wrote
  a row, so the assistant recovers what the stored rows let it trace, and refuses
  rather than guesses. It guarantees:

  - **No row is given to a job it cannot be traced to.** A pipeline row belongs to a
    job when the job's result store holds the row's result and every function result
    its source-info tokens name. An operator cache row belongs to a job when the job's
    result stores hold every function result its source-info tokens name. Two jobs
    with their own result stores get their own rows only. A row naming a result the
    job's stores do not hold (another job's, or a deleted one) is left out and
    counted. A row whose tokens name only sources cannot tell two jobs apart, and is
    carried for each job that reads it, as the earlier layout showed it to each.
  - **Rows two jobs share are claimed for each.** Jobs bound to the same sources under
    other slot names, with one result store, stored one row per entry. The assistant
    writes it under each job's node hash, and reports this as `rows claimed from a
    shared content hash`, naming the other jobs given, or the node hashes an earlier
    migration wrote the rows under. Rows a run of this version wrote are never
    reported as claims.
  - **Values are the stored values.** A row the current table already holds under a
    migrated key, written by an earlier migration or by a run, is checked against the
    earlier row. A run's row may differ only in what a run fills on its own: the
    recording time, the run id and `__computed`.
  - **Nothing is written until every job is loaded and every node planned.** A check
    that fails stops the migration and raises `NodeHashMigrationVerificationError`.
    Its `report` says which nodes were migrated, which failed and which were not
    attempted. A second run checks the rows already written again.
  - **Only the migrated tables are committed.** Other writes pending on the database
    handle stay pending.

  What it does not recover is what the earlier layout could not record per job. A
  claimed row keeps its provenance flags as stored. `__computed` is `true` for every
  job that claims a row the first job computed, and the provenance of the second job
  then reports `computed_here=True` where a run of this version would record
  `false`. `__computed` is provenance metadata: no cache lookup reads it.

  - It supports Delta Lake databases and writable SpiralDB databases that can list
    their tables. Any other database is refused before anything is written; run the
    job again instead.
  - The current layout requires a writer hash on every row. If a saved job uses a
    custom or unknown operator, migration names the operator and stops before writing.
  - A migrated node's default `as_source()` id includes the writer's node hash,
    as it does for a newly run job.
  - A node whose earlier table is not at its own path is skipped. The report names
    the earlier-layout tables under the node's name, and none of them is read.
  - It never deletes or changes a table of the earlier layout, and it never writes a
    result table (it reads them, to trace rows). Drop the earlier tables yourself once
    the migrated job reads its rows.
  - A second run writes nothing new. A job given twice is migrated once.
  - It skips, and counts, rows written under another data context, and rows whose
    stored key is not the earlier recipe's over their own columns.

### My file changed but nothing was recomputed

**Cause.** The column holds `pathlib.Path` values. A `Path` is identified by the path
string, not by the file's content.

**Fix.** Use `op.File(path)` in the source and `op.File` as the parameter type. See
[File and Path Types](concepts/file-types.md).

### Everything is recomputed although nothing changed

Check, in this order:

- **The job's `name`.** Results are stored under it. A different name is a different,
  empty place.
- **The database.** A new `InMemoryArrowDatabase()` is empty. So is a `DeltaTableDatabase`
  pointing at a different directory; a relative directory depends on where the script is
  run from.
- **The function's identity.** A renamed function, a renamed output column or a different
  major version starts from nothing.
- **The input values.** Results are filed by function and by the values the function
  receives, not by the steps upstream of it. Adding or reordering an upstream step does not
  recompute a function by itself; only rows whose input values changed are computed again.

### A function ran fewer times than there are rows

**Not a problem.** Results are stored per function and per input values. Rows whose inputs
are identical share one computation.

### The rows of a result come in a different order than before

**Not a problem, but be aware of it.** Rows read back from a database are not guaranteed to
be in the order they were first computed in. Sort when the order matters:
`df.sort_values([...tag columns...])`.

### An output file is missing although the pipeline "succeeded"

**Cause.** A function that writes a file stores the file's path as its result. If the file
is deleted later, a re-run finds the stored result, does not call the function, and returns
a path to nothing.

**Fix.** Delete output files and the database together, or bump the function's major
version to regenerate them.

## A script finishes its work but the process never exits

**Symptom.** A Python script that used a Delta database prints all of its output and then hangs,
and has to be killed. On Linux with Python 3.11 or 3.12 the process may instead end with
`terminate called without an active exception` and exit code 134 (SIGABRT). Notebooks are not
affected in the same way, because the kernel keeps running.

**Cause.** This is a bug in pyarrow, not in your pipeline
([apache/arrow#50482](https://github.com/apache/arrow/issues/50482),
[apache/arrow#54536](https://github.com/apache/arrow/issues/54536)). deltalake's default reader
goes through a filesystem written in Python. After a read returns, Arrow finishes cleaning it up
on a worker thread. If that cleanup runs while the interpreter is shutting down, the worker
cannot take the GIL and never finishes, and Arrow's thread pool waits for it forever. Your data
is not affected: the hang happens after every write has completed.

Any column type written in Python (a `pyarrow.ExtensionType` subclass) has the same problem,
whatever the filesystem: Arrow's worker threads hold references to the types of the columns they
read, and destroying the last reference to such a type takes the GIL.

**What Orcapod does.** `DeltaTableDatabase` and `DeltaTableSource` read **local** Delta tables
through a native pyarrow filesystem, and the column types of Orcapod's logical types live until
the process ends, so reading them is not affected. Tables on cloud storage
(`s3://`, `gs://`, `az://` and similar) still use deltalake's reader and can still hang at exit.
Reading a Delta table yourself with `deltalake.DeltaTable(...).to_pyarrow_table()` or
`to_pyarrow_dataset()` is affected too, whatever the storage. So is a logical type of your own whose
Arrow type you wrote as a class: build it with `make_arrow_extension_type`, which keeps it alive
([Logical type identifiers](concepts/logical-type-identifiers.md#declaring-the-identifier-of-your-own-type)).

**Workarounds.**

- Upgrade pyarrow once a release includes the fix
  ([apache/arrow#54467](https://github.com/apache/arrow/pull/54467)).
- In a script that reads a cloud Delta database, end it by flushing your outputs and calling
  `os._exit(0)`. That skips interpreter shutdown, where the hang happens. It also skips
  `atexit` handlers and other cleanup, so close files and flush databases first.
- When reading local Delta tables directly with deltalake, pass a native filesystem. Resolve
  `dt.table_uri` first: it is percent-encoded, and newer deltalake versions return a
  `file://` URI. A native filesystem avoids Python filesystem cleanup at shutdown.
  Handwritten Arrow extension types still require separate lifetime management.

  For example, with a small local Delta table opened as `dt`:

  ```python
  import deltalake
  import pyarrow
  import pyarrow.fs

  deltalake.write_deltalake("mice", pyarrow.table({"subject_id": ["mouse_01", "mouse_02"]}))
  dt = deltalake.DeltaTable("mice")
  ```

  ```python
  uri = dt.table_uri if "://" in dt.table_uri else "file://" + dt.table_uri
  fs, root = pyarrow.fs.FileSystem.from_uri(uri)
  dataset = dt.to_pyarrow_dataset(filesystem=pyarrow.fs.SubTreeFileSystem(root, fs))
  print(dataset.to_table().sort_by("subject_id").to_pylist())
  # [{'subject_id': 'mouse_01'}, {'subject_id': 'mouse_02'}]
  ```

## Installation

- **`pygraphviz` fails to build** (`fatal error: 'graphviz/cgraph.h' file not found`). You
  are installing a version of Orcapod older than 0.2, which required the Graphviz
  development headers. The latest stable release on PyPI, which a plain `uv add orcapod`
  installs, is 0.1.4 (0.3.0 was withdrawn). Install the latest 0.4.0 release candidate:
  `uv add "orcapod>=0.4.0rc7"`.
- **Python version.** Orcapod needs Python 3.11 or newer.
- **A release candidate is not installed.** `uv add orcapod` (like `pip install orcapod`)
  takes the latest stable release and skips pre-releases. Name a candidate version, at least:
  `uv add "orcapod>=0.4.0rc7"`.
