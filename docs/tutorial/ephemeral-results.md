# Ephemeral results

A step that makes a large intermediate, read only by the next step, need not be stored. This
tutorial marks such a step ephemeral, so the job holds its results in memory for the session
and stores only the small results after it.

**Before you start:** Parts 0 to 5 of the [core course](index.md#core-course), and
[Working with files](files.md).

You will:

- mark a step ephemeral with `ephemeral=True`
- see what the job stores, and what it holds only for the session
- see what a later session computes again

```python
import csv

import orcapod as op
from workshop_data import make_dataset
from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource

data_dir = make_dataset()


def spike_files():
    rows = []
    for session_dir in sorted((data_dir / "sessions").iterdir()):
        subject_id, session = session_dir.name.rsplit("_", 1)
        for path in sorted(session_dir.glob("spikes_*.csv")):
            rows.append(
                {
                    "subject_id": subject_id,
                    "session": session,
                    "probe": path.stem.removeprefix("spikes_"),
                    "spikes": op.File(path),
                }
            )
    return DictSource(
        data=rows,
        tag_columns=["subject_id", "session", "probe"], tag_only_columns=True,
        source_id="spike_files",
    )
```

## A large intermediate

The first step reads every spike time of a probe into a list: thousands of numbers per row. The
second keeps one number, the time of the last spike:

```python
calls = []


@function_pod(output_keys="spike_times")
def read_spike_times(spikes: op.File) -> list[float]:
    calls.append("read")
    with spikes.open(newline="") as f:
        return [float(row["time_s"]) for row in csv.DictReader(f)]


@function_pod(output_keys="last_spike_s")
def last_spike(spike_times: list[float]) -> float:
    calls.append("last")
    return max(spike_times)
```

Only `last_spike_s` is worth keeping. Mark the first step ephemeral where you record it:

```python
database = InMemoryArrowDatabase()


def build_job():
    job = PipelineJob(name="spikes", database=database)
    with job:
        times = read_spike_times.pod(spike_files(), label="spike_times", ephemeral=True)
        last_spike.pod(times, label="last_spike")
    return job


job = build_job()
print(job.run())
# Run of job 'spikes': all rows succeeded.
#   spike_times: 16 rows: 16 computed, 0 from store, 0 failed
#   last_spike: 16 rows: 16 computed, 0 from store, 0 failed
print(job.spike_times.ephemeral, job.last_spike.ephemeral)
# True False
```

## What is stored

The job's database holds the results of `last_spike` and the pipeline rows of both steps; the
spike times are only in the job's ephemeral database, in memory:

```python
def result_tables(db):
    return sorted(path[2] for path in db.list_table_paths() if path[-1] == "rdb_v1")


print(result_tables(database))
# ['last_spike']
print(sorted(path[0] for path in job.ephemeral_database.list_table_paths()))
# ['read_spike_times']
```

While the session lasts, `job.spike_times` reads the lists as any node does:

```python
first = job.spike_times.as_table().sort_by(
    [("subject_id", "ascending"), ("session", "ascending"), ("probe", "ascending")]
).to_pylist()[0]
print(first["subject_id"], first["probe"], len(first["spike_times"]))
# mouse_01 imec0 1736
```

## A later session

A new job over the same database starts with an empty ephemeral database. The spike times are
read again; the stored `last_spike` results are used:

```python
calls.clear()
later = build_job()
print(later.run())
# Run of job 'spikes': all rows succeeded.
#   spike_times: 16 rows: 16 computed, 0 from store, 0 failed
#   last_spike: 16 rows: 0 computed, 16 from store, 0 failed
print(calls.count("read"), calls.count("last"))
# 16 0
```

Mark a step ephemeral only when making its results again is cheap. To hold them somewhere other
than memory, pass a database to `job.set_ephemeral_database(...)`.
[Ephemeral Results](../concepts/ephemeral-results.md) explains the rest: what the flag does not
change, how a saved job keeps it, and the mistakes it refuses.
