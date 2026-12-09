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


def record_created(path: str, note: str = "") -> None:
    with LEDGER.open("a") as f:
        f.write(json.dumps({"path": path, "at": stamp(), "note": note}) + "\n")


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
    new_head = cm.publish()
    record_created(path, note)
    return new_head.table(path), new_head
