"""Probe 9 (added 2026-12-09): frozen commits and recover(); timestamp handling; a null into a
non-null field through merge_rows; merge_rows on timestamp and date keys.

Closes design revision 2's OPEN 4 (recover / republish, short of forcing an unknown outcome) and
OPEN 9 (null into non-null through merge_rows), and records how timestamps are kept.
"""

import datetime as dt

from typing import Any, cast

import pyarrow as pa
from common import client, create, project, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"


def d(*v):
    return pa.table({"v": pa.array(list(v), pa.int64())})


print(
    "== A. frozen commit: recover before and after publish, save/resume, publish twice"
)
name = f"{base}_frozen"
create(c, name, d(1))
head = p.branch("main")
cm = head.commit("frozen append")
cm.update_table(head.table(name).append(d(2)))
fz = cm.freeze()
try_("operation_id present", lambda: bool(fz.operation_id))
try_("recover() before publish (expect None)", lambda: fz.recover())
saved = fz.save()
print("   saved request is JSON of", len(saved), "chars")
h1 = try_("publish frozen", lambda: fz.publish().commit_id)
try_(
    "recover() after publish (expect the head)",
    lambda: getattr(fz.recover(), "commit_id", None),
)
try_("publish the same frozen commit again", lambda: fz.publish().commit_id)
rz = try_("resume_commit(saved)", lambda: p.resume_commit(saved))
if not isinstance(rz, Exception):
    try_(
        "recover() on the resumed commit",
        lambda: getattr(rz.recover(), "commit_id", None),
    )
    try_("publish the resumed commit", lambda: rz.publish().commit_id)
try_(
    "rows after three publications of one commit (expect [1, 2])",
    lambda: sorted(
        cast(list[Any], p.branch("main").table(name).to_arrow().column("v").to_pylist())
    ),
)
# A frozen commit that loses a conflict: recover() must say it did not publish.
head = p.branch("main")
c1 = head.commit("c1")
c1.update_table(head.table(name).append(d(3)))
c2 = head.commit("c2")
c2.update_table(head.table(name).append(d(4)))
c1.publish()
f2 = c2.freeze()
try_("publish the losing commit", lambda: f2.publish().commit_id)
try_("recover() on the losing commit (expect None)", lambda: f2.recover())

print("== B. timestamps: units and zones")
TS = {
    "ts_us_utc": pa.timestamp("us", tz="UTC"),
    "ts_us_tokyo": pa.timestamp("us", tz="Asia/Tokyo"),
    "ts_us_offset": pa.timestamp("us", tz="+09:00"),
    "ts_s_utc": pa.timestamp("s", tz="UTC"),
    "ts_ms_utc": pa.timestamp("ms", tz="UTC"),
    "ts_ns_utc": pa.timestamp("ns", tz="UTC"),
    "ts_us_naive": pa.timestamp("us"),
    "date32": pa.date32(),
    "date64": pa.date64(),
    "time32_s": pa.time32("s"),
    "time64_us": pa.time64("us"),
}
inst = dt.datetime(2026, 12, 9, 1, 2, 3, 456789, tzinfo=dt.timezone.utc)
for tname, typ in TS.items():
    if pa.types.is_timestamp(typ):
        val = inst if typ.tz else inst.replace(tzinfo=None)
        if typ.unit == "s":
            val = val.replace(microsecond=0)
        elif typ.unit == "ms":
            val = val.replace(microsecond=456000)
    elif typ == pa.date32() or typ == pa.date64():
        val = inst.date()
    else:
        val = (
            inst.time().replace(microsecond=0) if typ == pa.time32("s") else inst.time()
        )
    tbl = pa.table({"t": pa.array([val, None], typ)})
    r = try_(f"{tname}: create", lambda: create(c, f"{base}_time_{tname}", tbl))
    if isinstance(r, Exception):
        continue
    t = p.branch("main").table(f"{base}_time_{tname}")
    stored = t.schema().field("t").type
    back = t.to_arrow()
    read_back: list[Any] = back.column("t").cast(typ).to_pylist()  # pyright: ignore[reportAttributeAccessIssue]  # pyarrow's stub omits to_pylist on this union
    print(
        f"   written {typ} -> stored {stored} -> read {back.schema.field('t').type};"
        f" values equal: {read_back == tbl.column('t').to_pylist()}"
    )

print("== C. merge_rows on timestamp / date keys (source typed as stored)")
for kname, typ, a, b in (
    ("ts_us_utc", pa.timestamp("us", tz="UTC"), [1, 2], [2, 3]),
    ("ts_us_tokyo", pa.timestamp("us", tz="Asia/Tokyo"), [1, 2], [2, 3]),
    ("date32", pa.date32(), [1, 2], [2, 3]),
):
    name = f"{base}_tkey_{kname}"
    if isinstance(
        try_(
            f"{kname}: create",
            lambda: create(
                c,
                name,
                pa.table({"k": pa.array(a, typ), "v": pa.array([0, 0], pa.int64())}),
            ),
        ),
        Exception,
    ):
        continue
    head = p.branch("main")
    t = head.table(name)
    stored = t.schema().field("k").type
    src = pa.table({"k": pa.array(b, stored), "v": pa.array([1, 1], pa.int64())})
    try_(
        f"{kname}: merge (stored {stored}), expect inserted=1",
        lambda: t.merge_rows(src, ["k"], matched="ignore").inserted,
    )
    if stored != pa.timestamp("us", tz="UTC") and pa.types.is_timestamp(stored):
        src2 = pa.table(
            {
                "k": pa.array(b, pa.timestamp("us", tz="UTC")),
                "v": pa.array([1, 1], pa.int64()),
            }
        )
        try_(
            f"{kname}: merge with the key typed UTC instead",
            lambda: t.merge_rows(src2, ["k"], matched="ignore").inserted,
        )

print("== D. a null into a non-null field through merge_rows (non-key column)")
sch = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("v", pa.int32(), nullable=False),
    ]
)
name = f"{base}_nonnull_merge"
create(c, name, pa.table({"id": ["a"], "v": pa.array([1], pa.int32())}, schema=sch))
bad = pa.Table.from_arrays([pa.array(["b"]), pa.array([None], pa.int32())], schema=sch)
try_(
    "merge_rows inserting a null into non-null v",
    lambda: (
        p.branch("main").table(name).merge_rows(bad, ["id"], matched="ignore").inserted
    ),
)
bad_key = pa.Table.from_arrays(
    [pa.array([None], pa.string()), pa.array([5], pa.int32())], schema=sch
)
try_(
    "merge_rows with a null in the non-null key",
    lambda: (
        p.branch("main")
        .table(name)
        .merge_rows(bad_key, ["id"], matched="ignore")
        .inserted
    ),
)
