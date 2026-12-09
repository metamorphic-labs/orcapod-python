"""Probe 4: cost of merge_rows as write-if-missing on large tables (absolute seconds).

Usage: p04_merge_cost.py N [N ...]. Each table: rid binary(32 bytes, a hash-like record id;
plain variable binary because fixed_size_binary is refused), grp string, n int64, payload
string (~100 bytes). The merge source holds new rows and/or rows already stored; matched rows
are ignored, so only missing rows are written (write-if-missing).
"""

import hashlib
import resource
import sys
import time
import pyarrow as pa
import spiral  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from common import client, project, record_created, stamp  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"
SCHEMA = pa.schema(
    [
        pa.field("rid", pa.binary(), nullable=False),
        pa.field("grp", pa.string()),
        pa.field("n", pa.int64()),
        pa.field("payload", pa.string()),
    ]
)


def rows(start, count):
    ids = range(start, start + count)
    return pa.table(
        {
            "rid": pa.array(
                [hashlib.sha256(str(i).encode()).digest() for i in ids], pa.binary()
            ),
            "grp": pa.array([f"g{i % 97}" for i in ids], pa.string()),
            "n": pa.array(list(ids), pa.int64()),
            "payload": pa.array([("p%010d" % i) * 9 for i in ids], pa.string()),
        },
        schema=SCHEMA,
    )


def timed(label, fn):
    t0 = time.perf_counter()
    out = fn()
    dt = time.perf_counter() - t0
    print(f"  {label}: {dt:.3f} s", flush=True)
    return out, dt


def merge_publish(name, src, label):
    head = p.branch("main")
    t = head.table(name)
    m, dt_m = timed(
        f"{label} merge_rows (source {src.num_rows} rows)",
        lambda: t.merge_rows(src, ["rid"], matched="ignore", not_matched="insert"),
    )
    print(
        f"    inserted={m.inserted} updated={m.updated} deleted={m.deleted} new_version={m.table.version_id != t.version_id}"
    )
    if m.table.version_id == t.version_id:
        print("    nothing written; no commit")
        return dt_m, 0.0
    cm = head.commit(label)
    cm.update_table(m.table)
    _, dt_p = timed(f"{label} publish", lambda: cm.publish())
    return dt_m, dt_p


for N in [int(a) for a in sys.argv[1:]]:
    name = f"{base}_merge_{N}"
    print(f"== N={N} table {name}", flush=True)
    data, dt = timed("generate rows locally", lambda: rows(0, N))
    print(f"  arrow bytes: {data.nbytes / 1e6:.1f} MB")
    t_w, dt_w = timed("write_table", lambda data=data: p.write_table(data))
    head = p.branch("main")
    cm = head.commit(f"create {name}")
    cm.create_table(name, t_w)
    published, dt_p = timed("publish create", lambda: cm.publish())
    record_created(name, published, f"merge cost N={N}")
    del data
    for rep in (1, 2):
        merge_publish(name, rows(N + rep * 10_000_000, 1_000), f"rep{rep} 1k all-new")
        merge_publish(name, rows(rep * 1000, 1_000), f"rep{rep} 1k all-present")
        merge_publish(
            name,
            pa.concat_tables(
                [rows(rep * 20_000, 5_000), rows(N + rep * 10_000_000 + 5_000, 5_000)]
            ),
            f"rep{rep} 10k half-new",
        )
    merge_publish(name, rows(N + 50_000_000, 100_000), "100k all-new")
    # Alternative write-if-missing: anti-join done by a filtered scan, then append.
    head = p.branch("main")
    t = head.table(name)
    one = hashlib.sha256(b"123").digest()
    r, _ = timed(
        "lookup 1 key by filter scan",
        lambda: t.scan(
            filter=spiral.eq(spiral.column("rid"), spiral.literal(one))
        ).to_table(),
    )
    print(f"    rows found: {r.num_rows}")
    _, _ = timed("full scan of rid column", lambda: t.to_arrow(["rid"]).num_rows)
    src = rows(N + 60_000_000, 1_000)
    _, _ = timed("append 1k (no key check)", lambda: t.append(src))
print("max RSS MB:", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6)
