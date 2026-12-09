"""Drop, in one commit, every table this run's ledger names that still resolves at main; then
report every arbor_study_* name left at the project root (dropping none it did not create)."""

import json

from spiral.services.catalog.wire import (  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
    CatalogEmpty,
    CatalogListNamespaceRequest,
    CatalogNamespaceParent,
)
from common import client, LEDGER, project, PROJECT  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)


def root_names(head):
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
            (e.relative_path[0], e.resource.descriptor.resource_id)
            for e in page.entries
            if e.relative_path
        ]
        tok = page.next_page_token
        if not tok:
            return out


ledger = (
    {
        json.loads(line)["path"]
        for line in LEDGER.read_text().splitlines()
        if line.strip()
    }
    if LEDGER.exists()
    else set()
)
head = p.branch("main")
present = dict(root_names(head))
ours = sorted(n for n in ledger if n in present)
print(f"ledger names: {len(ledger)}; present at main ({head.commit_id}): {len(ours)}")
for n in ours:
    print("  ", n, present[n])
if ours:
    cm = head.commit("arbor probes: drop this run's tables")
    for n in ours:
        cm.drop_table(head.table(n))
    print("dropped in commit", cm.publish().commit_id)
left = [n for n, _ in root_names(p.branch("main")) if n.startswith("arbor_study_")]
print("arbor_study_* tables remaining at the root:", len(left), left)
