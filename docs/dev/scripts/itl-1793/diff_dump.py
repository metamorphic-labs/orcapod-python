"""Dump every datagram of many streams' iter_data (and async_iter_data) to a pickle."""

import asyncio
import datetime as dt
import pickle
import shutil
import sqlite3
import sys
import itertools
import warnings
from pathlib import Path

import polars as pl
import uuid_utils
import pyarrow as pa
from orcapod import PipelineJob, function_pod
from orcapod.core import data_function
from orcapod.core.datagrams import datagram
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import (
    ArrowTableSource,
    CSVSource,
    CachedSource,
    DataFrameSource,
    DeltaTableSource,
    DictSource,
    ListSource,
    SQLiteTableSource,
)
from orcapod.operators import (
    Batch,
    DropNulls,
    GroupBy,
    Join,
    MapData,
    MapTags,
    MergeJoin,
    Rejoin,
    SelectDataColumns,
    SemiJoin,
)


warnings.simplefilter("ignore")

# Deterministic result ids, so two runs can be compared field by field: every module
# that makes one reads ``uuid7`` from its own namespace when it is called.
_counter = itertools.count(1)


def _det_uuid7(*a, **k):
    return uuid_utils.UUID(int=(0x01 << 120) | next(_counter))


for _module in (data_function, datagram):
    setattr(_module, "uuid7", _det_uuid7)  # noqa: B010 - a module attribute

out_path, work = Path(sys.argv[1]), Path(sys.argv[2])
shutil.rmtree(work, ignore_errors=True)
work.mkdir(parents=True)
N = 2100  # crosses two conversion windows of 1024 rows


def table(n=N):
    return pa.table(
        {
            "subject": pa.array([f"m{i % 5}" for i in range(n)], pa.string()),
            "trial": pa.array(list(range(n)), pa.int32()),
            "amp": pa.array(
                [i * 0.25 if i % 9 else None for i in range(n)], pa.float32()
            ),
            "spikes": pa.array(
                [[i % 50, 1] if i % 4 else [] for i in range(n)], pa.list_(pa.int16())
            ),
            "label": pa.array(
                [f"l{i}" if i % 6 else None for i in range(n)], pa.large_string()
            ),
            "blob": pa.array([bytes([i % 256]) * 3 for i in range(n)], pa.binary()),
            "when": pa.array(
                [
                    dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
                    + dt.timedelta(seconds=i)
                    for i in range(n)
                ],
                pa.timestamp("us", tz="UTC"),
            ),
            "day": pa.array(
                [dt.date(2026, 1, 1 + i % 28) for i in range(n)], pa.date32()
            ),
        }
    )


def other(n=N):
    return pa.table(
        {
            "subject": pa.array([f"m{i % 5}" for i in range(n)], pa.string()),
            "trial": pa.array(list(range(n)), pa.int32()),
            "gain": pa.array([float(i % 13) for i in range(n)], pa.float64()),
        }
    )


def dump_dg(dg, kind):
    d = {}
    d["dict_all"] = repr(dg.as_dict(all_info=True))
    d["dict"] = repr(dg.as_dict())
    for nm, kw in (("table_all", {"all_info": True}), ("table", {})):
        t = dg.as_table(**kw)
        d[nm + "_schema"] = t.schema.to_string(
            show_field_metadata=True, show_schema_metadata=True
        )
        d[nm + "_values"] = repr(t.to_pylist())
    d["arrow_schema"] = dg.arrow_schema(all_info=True).to_string(
        show_field_metadata=True, show_schema_metadata=True
    )
    d["schema"] = repr(dg.schema(all_info=True))
    d["keys"] = repr(dg.keys(all_info=True))
    d["hash"] = dg.content_hash().to_string()
    d["context"] = dg.data_context_key
    d["meta"] = repr(dg.get_meta_info())
    if kind == "tag":
        d["system_tags"] = repr(dg.system_tags())
    else:
        d["source_info"] = repr(dg.source_info())
    return d


def dump_rows(rows):
    return [(dump_dg(t, "tag"), dump_dg(d, "data")) for t, d in rows]


async def collect_async(stream):
    return [row async for row in stream.async_iter_data()]


results = {}


def record(name, stream, do_async=True):
    results[name] = dump_rows(list(stream.iter_data()))
    if do_async:
        try:
            results[name + "@async"] = dump_rows(asyncio.run(collect_async(stream)))
        except Exception as e:
            results[name + "@async"] = f"ERR {type(e).__name__}: {e}"


def T():
    return ArrowTableSource(
        table(),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        source_id="events",
    )


def other_source():
    return ArrowTableSource(
        other(),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        source_id="gains",
    )


# --- sources of every kind
record("arrow_table", T())
record(
    "arrow_table_keyed",
    ArrowTableSource(
        table(),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        record_id_columns=["subject", "trial"],
        source_id="events_k",
    ),
)
record(
    "arrow_table_datatag",
    ArrowTableSource(
        table(),
        tag_columns=["subject", "trial"],
        tag_only_columns=False,
        source_id="events_dt",
    ),
)
record(
    "arrow_table_default_id",
    ArrowTableSource(table(200), tag_columns=["subject"], tag_only_columns=True),
)
record(
    "dict_source",
    DictSource(
        [{"k": i, "v": float(i), "d": {"a": i}, "s": [str(i)]} for i in range(300)],
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="dicts",
    ),
)
record(
    "list_source", ListSource("item", [i * 1.5 for i in range(300)], source_id="lst")
)
record(
    "data_frame",
    DataFrameSource(
        pl.from_arrow(other()),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        source_id="df",
    ),
)
csv = work / "t.csv"
pl.DataFrame(other()).write_csv(csv)
record(
    "csv",
    CSVSource(
        str(csv),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        source_id="csv",
    ),
)
delta = work / "delta"
pl.DataFrame(other()).write_delta(str(delta))
record(
    "delta",
    DeltaTableSource(
        str(delta),
        tag_columns=["subject", "trial"],
        tag_only_columns=True,
        source_id="delta",
    ),
)
db = work / "t.sqlite"
con = sqlite3.connect(db)
con.execute("create table t (k integer primary key, v real, s text)")
con.executemany(
    "insert into t values (?,?,?)",
    [(i, i * 0.5, f"s{i}" if i % 3 else None) for i in range(1500)],
)
con.commit()
con.close()
record("sqlite", SQLiteTableSource(str(db), "t", source_id="sq"))
record("cached", CachedSource(other_source(), cache_database=InMemoryArrowDatabase()))

# --- operators
record("join", Join()(T(), other_source()))
record("semijoin", SemiJoin()(T(), other_source()))
record(
    "merge_join",
    MergeJoin()(
        T().select_data_columns(["amp"]),
        ArrowTableSource(
            table().select(["subject", "trial", "amp"]),
            tag_columns=["subject", "trial"],
            tag_only_columns=True,
            source_id="e2",
        ),
    ),
)
record("batch", Batch(7)(T()))
record("group_by", GroupBy(["subject"])(T()))
record("select", SelectDataColumns(["amp", "spikes"])(T()))
record("map_tags", MapTags({"trial": "t"})(T()))
record("map_data", MapData({"amp": "amplitude"})(T()))
record("filter", T().filter(subject="m1") if hasattr(T(), "filter") else T())
record("drop_nulls", DropNulls(["amp", "label"])(T()))
record("add_tags", T().add_tags(run=3, cohort="A"))
record(
    "rejoin",
    Rejoin()(T().select_data_columns(["amp"]), T().select_data_columns(["label"])),
)
record(
    "index",
    Batch(3)(T()).index("spikes", 0, out="first")
    if False
    else Batch(3)(other_source()),
)
record(
    "chain",
    GroupBy(["subject"])(
        Join()(T(), other_source()).select_data_columns(["amp", "gain"])
    ),
)


# --- function pod streams
@function_pod(output_keys=["scaled", "tag_len"])
def scale(amp: float | None, label: str | None) -> tuple[float, int]:
    return (amp or 0.0) * 2.0, len(label or "")


@function_pod(output_keys="total")
def total(gain: list[float | None]) -> float:
    return sum(g or 0.0 for g in gain)


record("function_pod", scale.pod(T()))
record("function_pod_after_groupby", total.pod(GroupBy(["subject"])(other_source())))


# --- job nodes: sync run, load-only, async run
def build(job):
    with job:
        s = scale.pod(T(), label="scaled")
        j = Join()(s, other_source())
        g = GroupBy(["subject"])(j.select_data_columns(["gain"]))
        total.pod(g, label="totals")


dbase = InMemoryArrowDatabase()
job = PipelineJob(name="diffjob", database=dbase)
build(job)
job.run()
for name in sorted(job.nodes):
    record(f"job:{name}", job.nodes[name])
for name in ("scaled", "totals"):
    record(f"job_as_source:{name}", job.nodes[name].stored_source())
job2 = PipelineJob(name="diffjob", database=dbase)
build(job2)
job2.run(load_only=True)
for name in sorted(job2.nodes):
    record(f"job_load_only:{name}", job2.nodes[name])
job3 = PipelineJob(name="diffjob_async", database=InMemoryArrowDatabase())
build(job3)
asyncio.run(job3.run_async()) if asyncio.iscoroutinefunction(
    job3.run_async
) else job3.run_async()
for name in sorted(job3.nodes):
    record(f"job_async:{name}", job3.nodes[name])

with open(out_path, "wb") as f:
    pickle.dump(results, f)
print(
    len(results),
    "streams;",
    sum(len(v) for v in results.values() if isinstance(v, list)),
    "rows",
)
