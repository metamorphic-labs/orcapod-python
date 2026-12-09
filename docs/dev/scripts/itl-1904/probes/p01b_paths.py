"""Probe 1b: remaining name characters, root listing, the SDK path check's origin."""

import pyarrow as pa
from spiral.services.catalog.wire import (  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
    CatalogListNamespaceRequest,
    CatalogNamespaceParent,
    CatalogEmpty,
)
from common import client, create, project, PROJECT, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"
data = pa.table({"k": pa.array(["a"], pa.large_string())})


def list_root(head):
    out, tok = [], None
    while True:
        page = c.catalog.list_namespace(
            PROJECT,
            head.commit_id,
            CatalogListNamespaceRequest(
                parent=CatalogNamespaceParent(project_root=CatalogEmpty()),
                page_size=200,
                page_token=tok,
            ),
        )
        out += [
            (
                e.relative_path,
                e.resource.descriptor.to_json() if e.resource else None,
                e.has_children,
            )
            for e in page.entries
        ]
        tok = page.next_page_token
        if not tok:
            return out


try_("create colon name", lambda: create(c, f"{base}_a:b", data))
try_("create space name", lambda: create(c, f"{base}_a b", data))
try_("create @ name", lambda: create(c, f"{base}_a@b", data))
try_("create .. name", lambda: create(c, "..", data))
try_("create control-char name", lambda: create(c, f"{base}_a\tb", data))
# where is the slash refused: write_table first, then create_table (staging), no publish
t = p.write_table(data)
cm = p.branch("main").commit("probe")
try_(
    "stage create_table with slash (no publish)",
    lambda: cm.create_table(f"{base}_x/y", t),
)
try_(
    "orphan written table readable by id",
    lambda: c.table_by_id(t.resource_id, t.version_id).to_arrow().num_rows,
)
for path, desc, kids in try_("list root", lambda: list_root(p.branch("main"))) or []:
    print("  entry", path, desc, kids)
