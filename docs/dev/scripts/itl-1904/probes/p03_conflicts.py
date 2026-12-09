"""Probe 3: create at a taken path; what overlap means for publish conflicts."""

from typing import Any, cast

import pyarrow as pa
import spiral  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from common import client, create, project, record_created, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"


def d(*vals):
    return pa.table(
        {
            "k": pa.array([str(v) for v in vals], pa.large_string()),
            "v": pa.array(list(vals), pa.int64()),
        }
    )


def explain(e):
    if isinstance(e, spiral.PublishConflict):
        return f"PublishConflict details={e.details}"
    if isinstance(e, spiral.BranchMoved):
        return f"BranchMoved current={e.current}"
    return f"{type(e).__name__}: {e}"


def publish(label, cm):
    try:
        h = cm.publish()
        print(f"[OK ] publish {label}: new head {h.commit_id}")
        return h
    except Exception as e:  # noqa: BLE001
        print(f"[ERR] publish {label}: {explain(e)}")
        return e


T1, T2 = f"{base}_c1", f"{base}_c2"
create(c, T1, d(1, 2))
create(c, T2, d(1, 2))

print("== A. create_table at a taken name")
t = p.write_table(d(9))
cm = p.branch("main").commit("A")
r = try_("A: stage create_table at taken name", lambda: cm.create_table(T1, t))
if not isinstance(r, Exception):
    publish("A", cm)

print("== B. two commits create the same new name from one head")
head = p.branch("main")
cmA, cmB = head.commit("B1"), head.commit("B2")
cmA.create_table(f"{base}_same", p.write_table(d(1)))
cmB.create_table(f"{base}_same", p.write_table(d(2)))
r1 = publish("B1", cmA)
if not isinstance(r1, Exception):
    record_created(f"{base}_same", r1)
r2 = publish("B2", cmB)
try_(
    "B: which rows won",
    lambda: p.branch("main").table(f"{base}_same").to_arrow().column("v").to_pylist(),
)

print("== C. two writers append to the SAME table from one head")
head = p.branch("main")
w1, w2 = head.table(T1).append(d(3)), head.table(T1).append(d(4))
cm1, cm2 = head.commit("C1"), head.commit("C2")
cm1.update_table(w1)
cm2.update_table(w2)
publish("C1", cm1)
rC = publish("C2", cm2)
try_(
    "C: rows after",
    lambda: sorted(
        cast(list[Any], p.branch("main").table(T1).to_arrow().column("v").to_pylist())
    ),
)

print("== D. two writers on DIFFERENT tables from one head")
head = p.branch("main")
cm1, cm2 = head.commit("D1"), head.commit("D2")
cm1.update_table(head.table(T1).append(d(5)))
cm2.update_table(head.table(T2).append(d(5)))
publish("D1", cm1)
publish("D2", cm2)
try_("D: moved() of the stale pin", lambda: head.moved())

print("== E. commit1 touches T1+T2, commit2 touches T2 only")
head = p.branch("main")
cm1, cm2 = head.commit("E1"), head.commit("E2")
cm1.update_table(head.table(T1).append(d(6)))
cm1.update_table(head.table(T2).append(d(6)))
cm2.update_table(head.table(T2).append(d(7)))
publish("E1", cm1)
publish("E2", cm2)

print("== F. two merge_rows on the same table with DISJOINT keys")
head = p.branch("main")
m1 = head.table(T1).merge_rows(d(100), ["k"], matched="ignore")
m2 = head.table(T1).merge_rows(d(200), ["k"], matched="ignore")
cm1, cm2 = head.commit("F1"), head.commit("F2")
cm1.update_table(m1.table)
cm2.update_table(m2.table)
publish("F1", cm1)
publish("F2", cm2)

print("== G. create new name X vs create other name Y concurrently (namespace)")
head = p.branch("main")
cm1, cm2 = head.commit("G1"), head.commit("G2")
cm1.create_table(f"{base}_gx", p.write_table(d(1)))
cm2.create_table(f"{base}_gy", p.write_table(d(1)))
if not isinstance(g1 := publish("G1", cm1), Exception):
    record_created(f"{base}_gx", g1)
if not isinstance(g2 := publish("G2", cm2), Exception):
    record_created(f"{base}_gy", g2)

print("== head. drop T2 vs append to T2 concurrently")
head = p.branch("main")
cm1, cm2 = head.commit("H1"), head.commit("H2")
cm1.update_table(head.table(T2).append(d(8)))
cm2.drop_table(head.table(T2))
publish("H1 append", cm1)
publish("H2 drop", cm2)

print("== I. table version written from an OLD head, staged on the latest head")
H_old = p.branch("main")
v_old = H_old.table(T1).append(d(11))
H_new_cm = p.branch("main").commit("I0")
H_new_cm.update_table(p.branch("main").table(T1).append(d(12)))
publish("I0 (advance T1)", H_new_cm)
cm = p.branch("main").commit("I1")
try_("I: stage stale version on latest head", lambda: cm.update_table(v_old))
publish("I1", cm)

print("== J. retry after a conflict: reopen latest, redo, publish")
head = p.branch("main")
cm1, cm2 = head.commit("J1"), head.commit("J2")
cm1.update_table(head.table(T1).append(d(21)))
cm2.update_table(head.table(T1).append(d(22)))
publish("J1", cm1)
e = publish("J2", cm2)
if isinstance(e, Exception):
    L = p.branch("main")
    cm = L.commit("J2 retry")
    cm.update_table(L.table(T1).append(d(22)))
    publish("J2 retry", cm)
try_(
    "J: rows after",
    lambda: sorted(
        cast(list[Any], p.branch("main").table(T1).to_arrow().column("v").to_pylist())
    ),
)

print("== K. publish the same frozen commit twice (idempotency)")
head = p.branch("main")
cm = head.commit("K")
cm.update_table(head.table(T1).append(d(31)))
fz = cm.freeze()
saved = fz.save()
print("   saved frozen commit json length", len(saved))
h1 = try_("K: publish 1", lambda: fz.publish().commit_id)
h2 = try_("K: publish 2", lambda: fz.publish().commit_id)
try_(
    "K: rows with 31",
    lambda: p.branch("main").table(T1).to_arrow().column("v").to_pylist().count(31),
)
