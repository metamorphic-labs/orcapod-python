"""Probe 5: merge_rows key types, null and duplicate keys; then a 1M table with a bloom
filter on the key declared before its rows, to see whether merge_rows gets cheaper."""

import hashlib
import sys
import time
import pyarrow as pa
import spiral  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from spiral import add_bloom_filter  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from common import client, create, project, record_created, record_intended, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"


def merge_once(name, src, on):
    head = p.branch("main")
    t = head.table(name)
    m = t.merge_rows(src, on, matched="ignore", not_matched="insert")
    if m.table.version_id != t.version_id:
        cm = head.commit("merge")
        cm.update_table(m.table)
        cm.publish()
    return (m.inserted, m.updated, m.deleted)


KEYS = {
    "string": (pa.string(), ["a", "b"], ["b", "c"]),
    "large_string": (pa.large_string(), ["a", "b"], ["b", "c"]),
    "binary": (pa.binary(), [b"\x00a", b"\x00b"], [b"\x00b", b"\x00c"]),
    "large_binary": (pa.large_binary(), [b"a", b"b"], [b"b", b"c"]),
    "int64": (pa.int64(), [1, 2], [2, 3]),
    "int32": (pa.int32(), [1, 2], [2, 3]),
    "int8": (pa.int8(), [1, 2], [2, 3]),
    "uint64": (pa.uint64(), [1, 2**64 - 1], [2**64 - 1, 3]),
    "bool": (pa.bool_(), [True], [True, False]),
    "timestamp_us_utc": (pa.timestamp("us", tz="UTC"), [1, 2], [2, 3]),
    "timestamp_ns": (pa.timestamp("ns"), [1, 2], [2, 3]),
    "date32": (pa.date32(), [1, 2], [2, 3]),
    "float64": (pa.float64(), [1.0, 2.0], [2.0, 3.0]),
    "decimal128": (pa.decimal128(10, 2), [1, 2], [2, 3]),
    "duration_us": (pa.duration("us"), [1, 2], [2, 3]),
    "struct": (
        pa.struct([pa.field("x", pa.int64())]),
        [{"x": 1}, {"x": 2}],
        [{"x": 2}, {"x": 3}],
    ),
    "list": (pa.list_(pa.int64()), [[1], [2]], [[2], [3]]),
}
print(
    "== key types: table holds keys A, source holds B (one shared key); expect inserted=1"
)
for kname, (typ, a, b) in KEYS.items():
    name = f"{base}_key_{kname}"
    tbl = pa.table({"k": pa.array(a, typ), "v": pa.array(range(len(a)), pa.int64())})
    if isinstance(try_(f"{kname}: create", lambda: create(c, name, tbl)), Exception):
        continue
    stored = p.branch("main").table(name).schema().field("k").type
    src = pa.table({"k": pa.array(b, stored), "v": pa.array(range(len(b)), pa.int64())})
    try_(
        f"{kname}: merge on k (source typed as stored {stored})",
        lambda: merge_once(name, src, ["k"]),
    )
    if stored != typ:
        src2 = pa.table(
            {"k": pa.array(b, typ), "v": pa.array(range(len(b)), pa.int64())}
        )
        try_(
            f"{kname}: merge on k (source typed as written {typ})",
            lambda: merge_once(name, src2, ["k"]),
        )

print("== composite key (string, int64, timestamp)")
name = f"{base}_key_composite"
ct = pa.table(
    {
        "a": pa.array(["x", "x"], pa.string()),
        "b": pa.array([1, 2], pa.int64()),
        "t": pa.array([1, 1], pa.timestamp("us", tz="UTC")),
        "v": pa.array([0, 0], pa.int64()),
    }
)
create(c, name, ct)
src = pa.table(
    {
        "a": pa.array(["x", "y"], pa.string()),
        "b": pa.array([2, 2], pa.int64()),
        "t": pa.array([1, 1], pa.timestamp("us", tz="UTC")),
        "v": pa.array([5, 5], pa.int64()),
    }
)
try_("composite: merge", lambda: merge_once(name, src, ["a", "b", "t"]))

print("== null keys and duplicate source keys")
name = f"{base}_key_nulls"
create(
    c,
    name,
    pa.table({"k": pa.array(["a"], pa.string()), "v": pa.array([0], pa.int64())}),
)
nsrc = pa.table({"k": pa.array([None], pa.string()), "v": pa.array([1], pa.int64())})
try_("null key merge #1", lambda: merge_once(name, nsrc, ["k"]))
try_("null key merge #2 (same row again)", lambda: merge_once(name, nsrc, ["k"]))
try_(
    "rows after two null-key merges",
    lambda: p.branch("main").table(name).to_arrow().to_pylist(),
)
dsrc = pa.table(
    {"k": pa.array(["z", "z"], pa.string()), "v": pa.array([1, 2], pa.int64())}
)
try_("duplicate source keys", lambda: merge_once(name, dsrc, ["k"]))
# Table already holding a duplicate key: what does a matching merge do?
head = p.branch("main")
t = head.table(name).append(
    pa.table({"k": pa.array(["a"], pa.string()), "v": pa.array([9], pa.int64())})
)
cm = head.commit("dup")
cm.update_table(t)
cm.publish()
try_(
    "merge where the TABLE holds key 'a' twice (matched=ignore)",
    lambda: merge_once(
        name,
        pa.table(
            {"k": pa.array(["a", "q"], pa.string()), "v": pa.array([3, 3], pa.int64())}
        ),
        ["k"],
    ),
)
try_(
    "merge key column missing from source",
    lambda: merge_once(name, pa.table({"v": pa.array([3], pa.int64())}), ["k"]),
)
try_(
    "merge with a source missing a nullable column",
    lambda: merge_once(name, pa.table({"k": pa.array(["m"], pa.string())}), ["k"]),
)
try_(
    "rows",
    lambda: sorted(map(str, p.branch("main").table(name).to_arrow().to_pylist())),
)

if len(sys.argv) > 1:
    N = int(sys.argv[1])
    print(f"== bloom filter on rid, N={N}")
    SCHEMA = pa.schema(
        [
            pa.field("rid", pa.binary(), nullable=False),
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
                "n": pa.array(list(ids), pa.int64()),
                "payload": pa.array([("p%010d" % i) * 9 for i in ids], pa.string()),
            },
            schema=SCHEMA,
        )

    name = f"{base}_bloom_{N}"
    t0 = time.perf_counter()
    first = p.write_table(rows(0, 1))
    first = first.alter_schema([add_bloom_filter("rid")])
    first = first.append(rows(1, N - 1))
    head = p.branch("main")
    cm = head.commit("bloom create")
    cm.create_table(name, first)
    record_intended(name, "bloom")
    published = cm.publish()
    record_created(name, published, "bloom")
    print(f"  create with bloom filter: {time.perf_counter() - t0:.3f} s")
    for rep in (1, 2):
        for label, src in (
            ("1k all-new", rows(N + rep * 10_000_000, 1000)),
            ("1k all-present", rows(rep * 1000, 1000)),
        ):
            head = p.branch("main")
            t = head.table(name)
            t0 = time.perf_counter()
            m = t.merge_rows(src, ["rid"], matched="ignore")
            dt = time.perf_counter() - t0
            print(f"  rep{rep} {label}: merge_rows {dt:.3f} s inserted={m.inserted}")
            if m.inserted:
                cm = head.commit("m")
                cm.update_table(m.table)
                cm.publish()
    head = p.branch("main")
    t = head.table(name)
    one = hashlib.sha256(b"123").digest()
    t0 = time.perf_counter()
    s = t.scan(
        filter=spiral.eq(spiral.column("rid"), spiral.literal(one)),
        collect_metrics=True,
    )
    r = s.to_table()
    print(
        f"  lookup 1 key by filter scan: {time.perf_counter() - t0:.3f} s rows={r.num_rows} metrics={s.metrics()}"
    )
