# Ephemeral Results

A [`PipelineJob`](pipeline-job.md) stores every function result, so a later run computes only
what is not stored yet. Some steps make results you do not want to keep: a large intermediate,
such as a smoothed trace or the full list of spike times, that only the next step reads, and
that is cheap to make again. Mark such a step **ephemeral**: the job holds its results for the
session, in memory, and stores nothing of them.

## Marking a step

Pass `ephemeral=True` where the step is recorded, next to `label`:

```python
from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource

calls = []


@function_pod(output_keys="smoothed")
def smooth(trace: list[float]) -> list[float]:
    calls.append("smooth")
    return [v / 2 for v in trace]


@function_pod(output_keys="peak")
def peak(smoothed: list[float]) -> float:
    calls.append("peak")
    return max(smoothed)


traces = DictSource(
    data=[
        {"cell": "c1", "trace": [1.0, 4.0, 2.0]},
        {"cell": "c2", "trace": [3.0, 0.0, 5.0]},
    ],
    tag_columns=["cell"], tag_only_columns=True,
    source_id="traces",
)
database = InMemoryArrowDatabase()


def build_job():
    job = PipelineJob(name="traces", database=database)
    with job:
        smoothed = smooth.pod(traces, label="smoothed", ephemeral=True)
        peak.pod(smoothed, label="peak")
    return job


job = build_job()
print(job.run())
# Run of job 'traces': all rows succeeded.
#   smoothed: 2 rows: 2 computed, 0 from store, 0 failed
#   peak: 2 rows: 2 computed, 0 from store, 0 failed
print(job.peak.as_table().sort_by("cell").to_pylist())
# [{'cell': 'c1', 'peak': 2.0}, {'cell': 'c2', 'peak': 2.5}]
```

`smoothed` is computed and handed to `peak` as usual, and `job.smoothed` reads its rows while
the session lasts. The flag is the step's: each step is ephemeral or not, so a pipeline can
hold some results for the session and store others. `job.smoothed.ephemeral` tells which.

The same keyword works in a [`Pipeline`](pipeline-job.md#pipeline-a-blueprint-without-data)
blueprint, and a job made from the blueprint keeps it.

## Where the results go

The job holds ephemeral results in its **ephemeral database**, an `InMemoryArrowDatabase` it
makes itself when it is compiled with an ephemeral step. A job compiles when its
`with job:` block ends, so the database is there right after it. A job made with
`auto_compile=False` has none (`job.ephemeral_database` is `None`) until `job.compile()`,
unless it was given one with `job.set_ephemeral_database` or an import of an ephemeral step
(`job.add_from_template`) made one:

```python
print(type(job.ephemeral_database).__name__)
# InMemoryArrowDatabase

manual = PipelineJob(name="traces", database=InMemoryArrowDatabase(), auto_compile=False)
with manual:
    smooth.pod(traces, label="smoothed", ephemeral=True)
print(manual.ephemeral_database)
# None
manual.compile()
print(type(manual.ephemeral_database).__name__)
# InMemoryArrowDatabase
```

To hold them somewhere else, for example in a scratch Delta table on fast local disk, give the
job another database with `job.set_ephemeral_database(database)`, before or after recording.
Whatever the database, the job never saves it, and `set_ephemeral_database(None)` is refused
while a step is ephemeral. Only the default ends with the job: a database you give lives as
long as you keep it, and the job deletes nothing from it.

`job.set_ephemeral_database` gives the database to every function node of the job. A
database given to one node (`node.set_ephemeral_database(database)`) is that node's own: when
later steps or an imported template give the job its ephemeral database, the node keeps its
own, so the results it holds stay readable.

A function node given another ephemeral database, or its first one, drops the run it holds, as `clear_cache()`
does: its next run never loads from the previous ephemeral database. It loads from the new
one, or from the job's own database where that holds a result for the input (below), and
computes the rest. After a full run on database A, a full run on database B and a switch
back to A, a load-only run serves A's results: the newest record whose result A holds,
although a newer record names a result only B holds; a full run back on A finds them too
and computes nothing. Every change of database counts as a change, so a source over the node
(`node.stored_source()`) reads again at its next check, however often the node switches.

If a switch is interrupted part way, as after any interrupted change to a job, the job
refuses runs, data reads and changes. Inspection still works: `job.diagram()` draws the
pipeline, and `job.is_runnable(label)` returns `False` for every step. Build the job again,
or load it afresh with `PipelineJob.load`, before using it; what the job's databases store
is unaffected.

What an ephemeral step still writes to the job's database:

- Its **pipeline rows**: which input rows the step saw, and a mark that their results are
  ephemeral, as for any step's [provenance](provenance.md).
- Nothing else. A result the job's database already holds for the same input (stored by an
  earlier, non-ephemeral run of the step) is used instead of computing; no new result is
  written there.

A function pod that declares its own result database (`@function_pod(..., result_database=db)`
or `pod_cache_database=db`) would store the step's results there, so it cannot be ephemeral
(below).

## A later session

The ephemeral database lasts as long as the job object. A new job (a new process, a loaded
job, or another `PipelineJob` over the same database) starts a new session with an empty one.
Its ephemeral steps compute their results again; the steps after them read their own stored
results:

```python
calls.clear()
later = build_job()
print(later.run())
# Run of job 'traces': all rows succeeded.
#   smoothed: 2 rows: 2 computed, 0 from store, 0 failed
#   peak: 2 rows: 0 computed, 2 from store, 0 failed
print(calls)
# ['smooth', 'smooth']
```

Within one session a second run computes nothing, as for any job. A load-only run
(`job.run(load_only=True)`) computes nothing at all, so in a new session it loads nothing for an
ephemeral step, and the steps after it report incomplete inputs.

## When to use it, and when not

Use it for an intermediate that is

- large, so storing it costs disk and time;
- cheap to make again from the stored inputs;
- read by later steps of the same run, not by you a week later.

Do not use it for

- a result that is expensive to compute: every new session computes it again;
- a result you want to inspect, trace or share after the session: it is not stored;
- a function that takes the invocation context (`ctx_arg`): its stored results record
  the actions it delivered, so `ephemeral=True` on such a step is refused;
- a function pod that declares its own result database: it would keep the results, so
  `ephemeral=True` on such a step is refused too. Drop one or the other. Whether to allow
  the combination is to be revisited in ITL-2192.

## What the flag does not change

The flag decides only where a step's new results are written. It enters no hash, identity or
stored path of the pipeline: the step's content hash, pipeline hash, node hash, `uri` and table
paths are the same with and without it, so marking a step ephemeral (or no longer ephemeral)
moves no stored row. The one exception is the saved document itself, which holds the flag: a
job [published to a repository](pipeline-job.md#publishing-jobs-to-a-repository) with only the
flag changed is a new version, with the same job hash. It is saved with the job (every function node in a saved file says `"ephemeral": true` or
`false`), and a loaded job keeps it. A saved function node without the flag (a file saved by
an earlier version) is refused on load, with a message naming the node. To migrate such a
file, record the job again with this version of Orcapod and save it, or add
`"ephemeral": false` (or `true` for a step that must stay ephemeral) to each function node
in the saved file, load it, and save it again.

## Mistakes it refuses

Each is refused when the step is recorded or the job is built, never in the middle of a run:

| You did | Raised |
|---|---|
| `ephemeral=True` on a pod applied to a stream outside `with job:` or `with pipeline:` | `ValueError` (nothing is kept there anyway) |
| `ephemeral=True` on a function that takes the invocation context | `ValueError` |
| `ephemeral=True` on a function pod that declares its own result database | `ValueError` |
| Bound a function proxy of an ephemeral step, directly or through other proxies, to a function with its own result database | `ValueError` at compile or before the run reads anything |
| Recorded one step twice, once ephemeral and once not | `ValueError` |
| `job.set_ephemeral_database(None)` with an ephemeral step | `ValueError` |

Bind a function proxy before you run the job. The check follows the binding chain as it is
when the compile or the run starts; changing a binding (or anything else in the pipeline)
while a run is in progress is unsupported, and what that run then does is undefined.

For a walk through on the workshop data see the short tutorial
[Ephemeral results](../tutorial/ephemeral-results.md).
