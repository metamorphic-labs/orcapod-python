"""Probe 7: a null in a non-null field; Arrow extension types; two separate writer processes."""

import os
import subprocess
import sys
import time
from typing import Any, cast

import pyarrow as pa
from common import client, create, LEDGER, project, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

if len(sys.argv) > 1 and sys.argv[1] == "writer":
    # child: pin head, append, wait for go file, publish
    name, val, go = sys.argv[2], int(sys.argv[3]), sys.argv[4]
    c = client()
    p = project(c)
    head = p.branch("main")
    cm = head.commit(f"proc {val}")
    cm.update_table(
        head.table(name).append(pa.table({"v": pa.array([val], pa.int32())}))
    )
    print(f"proc {val} pinned {head.commit_id}", flush=True)
    while not __import__("os").path.exists(go):
        time.sleep(0.05)
    try:
        print(f"proc {val} published {cm.publish().commit_id}", flush=True)
    except Exception as e:
        print(f"proc {val} {type(e).__name__}: {getattr(e, 'details', e)}", flush=True)
    sys.exit(0)

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"
sch = pa.schema(
    [pa.field("id", pa.string(), nullable=False), pa.field("v", pa.int32())]
)
t, _ = create(
    c,
    f"{base}_nonnull",
    pa.table({"id": ["a"], "v": pa.array([1], pa.int32())}, schema=sch),
)
bad = pa.Table.from_arrays(
    [pa.array([None], pa.string()), pa.array([2], pa.int32())], schema=sch
)
print("pyarrow validate of bad:", end=" ")
print(try_("validate(full=True)", lambda: bad.validate(full=True)))
try_(
    "append a null into a non-null field",
    lambda: (
        p.branch("main").table(f"{base}_nonnull").append(bad).to_arrow().to_pylist()
    ),
)
try_(
    "merge a null into a non-null field",
    lambda: (
        p.branch("main")
        .table(f"{base}_nonnull")
        .merge_rows(
            pa.Table.from_arrays(
                [pa.array(["b"]), pa.array([None], pa.int32())], schema=sch
            ),
            ["id"],
        )
        .inserted
    ),
)
try_(
    "create table whose non-null column holds a null",
    lambda: create(c, f"{base}_nonnull2", bad),
)


class Ext(pa.ExtensionType):
    def __init__(self):
        super().__init__(pa.int64(), "orcapod.study_ext")

    def __arrow_ext_serialize__(self):
        return b'{"value_hash":"stored","version":1}'

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return Ext()


pa.register_extension_type(Ext())  # pyright: ignore[reportArgumentType]  # pyarrow's stub names the legacy class
et = pa.table(
    {"e": pa.ExtensionArray.from_storage(Ext(), pa.array([1, 2], pa.int64()))}
)
r = try_(
    "create table with a registered extension type column",
    lambda: create(c, f"{base}_ext", et),
)
if not isinstance(r, Exception):
    print("   stored schema:", r[0].schema())
    print("   read schema:", r[0].to_arrow().schema)
pa.unregister_extension_type("orcapod.study_ext")

WRITER_WAIT_S = 300


def run_writers(pairs: list[tuple[int, str]], go: str) -> None:
    """Start one writer process per (value, table), release them together, and print what
    each did; a writer still running after WRITER_WAIT_S is killed, and every child is
    reaped and the marker removed whatever fails."""
    procs = [
        subprocess.Popen(
            [sys.executable, __file__, "writer", nm, str(val), go],
            stdout=subprocess.PIPE,
            text=True,
        )
        for val, nm in pairs
    ]
    try:
        time.sleep(12)
        open(go, "w").close()
        for pr in procs:
            print(pr.communicate(timeout=WRITER_WAIT_S)[0].strip())
    finally:
        for pr in procs:
            if pr.poll() is None:
                pr.kill()
                print(f"writer {pr.pid} killed after {WRITER_WAIT_S} s")
            pr.wait()
        if os.path.exists(go):
            os.remove(go)


print("== two separate processes, same table, publish at once")
name = f"{base}_procs"
create(c, name, pa.table({"v": pa.array([0], pa.int32())}))
go = str(LEDGER.parent / f".go_{S}")
run_writers([(1, name), (2, name)], go)
print(
    "rows:",
    sorted(
        cast(list[Any], p.branch("main").table(name).to_arrow().column("v").to_pylist())
    ),
)
print("== two separate processes, different tables")
n2 = f"{base}_procs2"
create(c, n2, pa.table({"v": pa.array([0], pa.int32())}))
run_writers([(3, name), (4, n2)], go)
