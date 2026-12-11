"""Probe 1: basic create/publish/read, path grammar and its limits, root listing."""

import pyarrow as pa
import spiral  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from spiral.services.catalog.wire import (  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
    CatalogListNamespaceRequest,
    CatalogNamespaceParent,
    CatalogEmpty,
    CatalogPrefixParent,
)
from common import client, create, project, PROJECT, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"
print("spiral-sdk", spiral.__name__, "stamp", S)
data = pa.table(
    {"k": pa.array(["a", "b"], pa.large_string()), "v": pa.array([1, 2], pa.int64())}
)


def list_root(head, prefix=None):
    parent = (
        CatalogNamespaceParent(
            prefix=CatalogPrefixParent(segments=prefix)  # pyright: ignore[reportCallIssue]  # records the SDK's refusal of this form
        )
        if prefix
        else CatalogNamespaceParent(project_root=CatalogEmpty())
    )
    page = c.catalog.list_namespace(
        PROJECT,
        head.commit_id,
        CatalogListNamespaceRequest(parent=parent, page_size=200),
    )
    return [
        (e.relative_path, e.resource.descriptor.resource_id if e.resource else None)
        for e in page.entries
    ]


head = p.branch("main")
print("main head commit:", head.commit_id)
r = try_("list root (before)", lambda: list_root(head))

# 1. plain root name
t, h = try_("create plain", lambda: create(c, f"{base}_plain", data))
try_("read back plain", lambda: h.table(f"{base}_plain").to_arrow().to_pylist())
try_("table address", lambda: h.table(f"{base}_plain").address)
# 2. slash path (dataset-like)
try_("create slash path a/b/c", lambda: create(c, f"{base}_ds/sub/tbl", data))
try_(
    "resolve slash path",
    lambda: p.branch("main").table(f"{base}_ds/sub/tbl").to_arrow().num_rows,
)
try_("list prefix", lambda: list_root(p.branch("main"), [f"{base}_ds"]))
try_("list prefix sub", lambda: list_root(p.branch("main"), [f"{base}_ds", "sub"]))
# 3. dot in name
try_("create dotted name", lambda: create(c, f"{base}_dot.x.y", data))
# 4. odd characters
try_("create colon/at/space name", lambda: create(c, f"{base}_c:o@l n", data))
try_("create name with :: and =", lambda: create(c, f"{base}_a::b=c", data))
# 5. segment length 255 / 256 bytes
seg255 = (f"{base}_L" + "x" * 255)[:255]
seg256 = (f"{base}_M" + "x" * 256)[:256]
try_("create 255-byte segment", lambda: create(c, seg255, data))
try_("create 256-byte segment", lambda: create(c, seg256, data))
# 6. 64 vs 65 segments
segs64 = "/".join([f"{base}_D64"] + ["s"] * 63)
segs65 = "/".join([f"{base}_D65"] + ["s"] * 64)
try_("create 64 segments", lambda: create(c, segs64, data))
try_("create 65 segments", lambda: create(c, segs65, data))
# 7. empty segment / dot segment
try_("create empty segment a//b", lambda: create(c, f"{base}_E//b", data))
try_("create dot segment a/./b", lambda: create(c, f"{base}_F/./b", data))
try_("create path with leading slash", lambda: create(c, f"/{base}_G", data))
# 8. a table under a table's path
try_(
    "create child under existing table plain/child",
    lambda: create(c, f"{base}_plain/child", data),
)
# 9. Unicode
try_("create unicode name", lambda: create(c, f"{base}_ünï", data))
try_(
    "list root (after, ours)",
    lambda: [e for e in list_root(p.branch("main")) if str(e[0]).find(base) >= 0],
)
