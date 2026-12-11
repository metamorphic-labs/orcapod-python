"""Probe 6: what drop does; whether old versions stay readable; re-create at a dropped name."""

import pyarrow as pa
from common import (  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script
    client,
    create,
    project,
    PROJECT,
    record_created,
    record_intended,
    stamp,
    try_,
)

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"


def d(*v):
    return pa.table({"v": pa.array(list(v), pa.int64())})


name = f"{base}_drop"
t1, h1 = create(c, name, d(1))
head = p.branch("main")
v2 = head.table(name).append(d(2))
cm = head.commit("v2")
cm.update_table(v2)
h2 = cm.publish()
t2 = h2.table(name)
print(
    "resource",
    t2.resource_id,
    "v1",
    t1.version_id,
    "v2",
    t2.version_id,
    "commit before drop",
    h2.commit_id,
)
head = p.branch("main")
cm = head.commit("drop")
cm.drop_table(head.table(name))
h3 = cm.publish()
print("drop published at commit", h3.commit_id)
try_(
    "resolve name at main after drop",
    lambda: p.branch("main").table(name).to_arrow().num_rows,
)
try_(
    "resolve name at the pre-drop commit (snapshot_at)",
    lambda: p.snapshot_at(h2.commit_id).table(name).to_arrow().column("v").to_pylist(),
)
try_(
    "client.table(project, name@c<pre-drop commit>)",
    lambda: (
        c.table(PROJECT, f"{name}@c{h2.commit_id}").to_arrow().column("v").to_pylist()
    ),
)
try_(
    "client.table(project, name@v<v1>) at main",
    lambda: (
        c.table(PROJECT, f"{name}@v{t1.version_id}").to_arrow().column("v").to_pylist()
    ),
)
try_(
    "table_by_id(resource, v1) after drop",
    lambda: (
        c.table_by_id(t1.resource_id, t1.version_id).to_arrow().column("v").to_pylist()
    ),
)
try_(
    "table_by_id(resource, v2) after drop",
    lambda: (
        c.table_by_id(t2.resource_id, t2.version_id).to_arrow().column("v").to_pylist()
    ),
)
r = try_("re-create a table at the dropped name", lambda: create(c, name, d(7)))
if not isinstance(r, Exception):
    print(
        "   new resource id",
        r[0].resource_id,
        "same as dropped?",
        r[0].resource_id == t1.resource_id,
    )
else:
    # The cases below need a table: give them their own fixture.
    name = f"{base}_fixture"
    create(c, name, d(7))
    print("   re-creation failed: the cases below use", name)
# Two changes of one table in one commit, and many tables in one commit
head = p.branch("main")
cm = head.commit("multi")
a = head.table(name).append(d(8))
try_(
    "stage the same table twice in one commit",
    lambda: (cm.update_table(a), cm.update_table(a.append(d(9)))),
)
head = p.branch("main")
cm = head.commit("chain")
cm.update_table(
    head.table(name)
    .append(d(8))
    .append(d(9))
    .merge_rows(d(9, 10), ["v"], matched="ignore")
    .table
)
try_(
    "one commit with a chain append->append->merge on one table",
    lambda: cm.publish().table(name).to_arrow().column("v").to_pylist(),
)
# create + drop + update several tables in one commit (the 'one commit per run' shape)
head = p.branch("main")
cm = head.commit("run")
names = [f"{base}_run_{i}" for i in range(5)]
for n in names:
    cm.create_table(n, p.write_table(d(1)))
    record_intended(n)
cm.update_table(head.table(name).append(d(11)))
r = try_(
    "one commit creating 5 tables and appending to a 6th",
    lambda: cm.publish(),
)
if not isinstance(r, Exception):
    for n in names:
        record_created(n, r)
# commit log: what history keeps
record_intended(name + "_renamed", "rename of " + name)
renamed = try_(
    "rename the table",
    lambda: (
        lambda head: (
            lambda cm: (
                cm.rename_table(head.table(name), name + "_renamed"),
                cm.publish(),
            )
        )(head.commit("rename"))
    )(p.branch("main")),
)
if not isinstance(renamed, Exception):
    record_created(name + "_renamed", renamed[1], "rename of " + name)
try_("old name after rename", lambda: p.branch("main").table(name).version_id)
try_(
    "new name after rename",
    lambda: (
        p.branch("main").table(name + "_renamed").to_arrow().column("v").to_pylist()
    ),
)
