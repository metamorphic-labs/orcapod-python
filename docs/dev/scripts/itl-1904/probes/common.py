"""Shared helpers for the arbor study. Writes only to the throwaway project."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from collections.abc import Callable
from pathlib import Path
from typing import Any

import spiral  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra

# The throwaway project every probe writes to; required, never a default.
PROJECT = os.environ["ARBOR_PROBE_PROJECT"]
HERE = Path(__file__).resolve().parent
# The run's output folder (raw-<date>-sdk-<version>/) holds the ledger of created tables.
LEDGER = (
    Path(os.environ.get("ARBOR_PROBE_RAW", HERE.parent / "raw"))
    / "created_tables.jsonl"
)


def client() -> spiral.Client:
    return spiral.Client()


def project(c: spiral.Client) -> spiral.Project:
    return c.project(PROJECT)


def stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _append_to_ledger(entry: dict[str, Any]) -> None:
    # The folder may not exist in a fresh checkout: make it before the first entry, which
    # comes before the first remote write (``record_intended``).
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    with LEDGER.open("a") as f:
        f.write(json.dumps(entry) + "\n")


def record_intended(path: str, note: str = "") -> None:
    """Record, before publishing, a table this run is about to create (no resource id yet).

    If the run stops between publishing and ``record_created``, cleanup sees the name and
    lists it for manual review: it cannot prove the table is this run's without an id.
    """
    _append_to_ledger({"path": path, "at": stamp(), "note": note, "intended": True})


def record_created(path: str, published: Any, note: str = "") -> None:
    """Record a table this run created, with its resource id in the head that published it.

    ``published`` is the head ``publish()`` returned: the id is read from that snapshot, never
    from ``main`` later, where another writer may have bound the name to another table since.
    Cleanup drops a table only when the resource bound at its name has an id recorded here.
    """
    resource_id = str(published.table(path).resource_id)
    _append_to_ledger(
        {"path": path, "at": stamp(), "note": note, "resource_id": resource_id}
    )


def try_(label: str, fn: Callable[[], Any]) -> Any:
    t0 = time.perf_counter()
    try:
        out = fn()
        dt = time.perf_counter() - t0
        print(f"[OK  {dt:8.3f}s] {label}: {out!r}"[:2000])
        return out
    except Exception as e:  # noqa: BLE001
        dt = time.perf_counter() - t0
        print(
            f"[ERR {dt:8.3f}s] {label}: {type(e).__module__}.{type(e).__name__}: {e}"[
                :3000
            ]
        )
        return e


def create(c, path: str, data, note: str = ""):
    """Write a new table and publish it at path in one commit. Returns (table, head)."""
    p = project(c)
    t = p.write_table(data)
    head = p.branch("main")
    cm = head.commit(f"arbor study: create {path}")
    cm.create_table(path, t)
    record_intended(path, note)
    new_head = cm.publish()
    record_created(path, new_head, note)
    return new_head.table(path), new_head
