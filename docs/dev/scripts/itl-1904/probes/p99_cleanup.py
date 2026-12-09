"""Drop, in one commit, every table this run's ledger recorded whose resource is still bound at
its name at main; list a recorded name bound to another resource (or recorded without an id)
for a manual check; then report every arbor_study_* name left at the project root."""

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


entries = (
    [json.loads(line) for line in LEDGER.read_text().splitlines() if line.strip()]
    if LEDGER.exists()
    else []
)
# Each name with the resource ids this run recorded for it (an intent has none).
recorded: dict[str, set[str]] = {}
for entry in entries:
    ids = recorded.setdefault(entry["path"], set())
    if entry.get("resource_id"):
        ids.add(entry["resource_id"])
head = p.branch("main")
present = {n: str(rid) for n, rid in root_names(head)}
# Ours only when the resource bound at the name now is one this run recorded: a name
# taken by another table since is never dropped.
ours = sorted(n for n, ids in recorded.items() if present.get(n) in ids)
unproven = sorted(n for n, ids in recorded.items() if n in present and n not in ours)
print(f"ledger names: {len(recorded)}; ours at main ({head.commit_id}): {len(ours)}")
for n in ours:
    print("  ", n, present[n])
for n in unproven:
    print(
        "   NOT dropped (no recorded id matches; check by hand):",
        n,
        present[n],
        sorted(recorded[n]),
    )
if ours:
    cm = head.commit("arbor probes: drop this run's tables")
    for n in ours:
        cm.drop_table(head.table(n))
    print("dropped in commit", cm.publish().commit_id)
left = [n for n, _ in root_names(p.branch("main")) if n.startswith("arbor_study_")]
print("arbor_study_* tables remaining at the root:", len(left), left)
