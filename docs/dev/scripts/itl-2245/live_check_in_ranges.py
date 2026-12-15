"""Live check of ``where()`` with several windows of one column (ITL-2245).

Builds one throwaway keyed table in a test project, key ``(session string, t int64)``,
``SESSIONS`` sessions of ``ROWS`` consecutive ``t`` values, data ``value int64``. Reads it
once without a restriction (the reference: one plain scan, filtered here with pyarrow),
then through ``SpiralDBTableSource.where`` with:

* (a) several windows on one prefix (``in_ranges`` with ``by="session"``, one session);
* (b) windows per prefix, written as an or (``|``) of ranges and as ``in_ranges``: the
  two conditions must be equal and read the same rows;
* (c) the same windows with the key-range cap forced low (``_MAX_KEY_RANGES = 3``).

Each restricted read must equal the reference filtered locally (exactness). The plan
each read sends is recorded by wrapping the connector's read planner: the number of key
ranges and whether a filter was sent. Wall seconds are given for every read. The table
is dropped at the end, also after a failure. Standard output is redacted (no project,
table name or id); standard error names the table created and dropped. Only standard
output is committed, as ``live_check_in_ranges.out``.

Usage (from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``)::

    uv run --extra spiraldb python docs/dev/scripts/itl-2245/live_check_in_ranges.py
"""

from __future__ import annotations

import os
import sys
import time
import traceback
import urllib.parse
import uuid
import warnings
from typing import Any, cast

import numpy as np
import pyarrow as pa

from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition, col

import spiral as sp  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install

SESSIONS = int(os.environ.get("PROBE_SESSIONS", "3"))
ROWS = int(os.environ.get("PROBE_ROWS", "20000"))
DATASET = "itl2245_probe"

_SECRETS: list[str] = []
_PLANS: list[tuple[int | None, bool]] = []


def redact(text: str) -> str:
    """Return ``text`` with every identifier of the table replaced by ``<redacted>``."""
    for secret in _SECRETS:
        if secret:
            text = text.replace(secret, "<redacted>")
    return text


def say(*parts: object) -> None:
    """Print ``parts``, joined by spaces, redacted, to standard output."""
    print(redact(" ".join(str(p) for p in parts)), flush=True)


def record_plans() -> None:
    """Wrap the read planner so every planned scan's key ranges are recorded."""
    plan_read = connector_module._plan_read  # pyright: ignore[reportPrivateUsage]

    def recording(*args: Any, **kwargs: Any) -> Any:
        plan = plan_read(*args, **kwargs)
        ranges = plan.key_ranges
        _PLANS.append(
            (None if ranges is None else len(ranges), plan.predicate is not None)
        )
        return plan

    connector_module._plan_read = recording  # pyright: ignore[reportPrivateUsage]


def keys(table: pa.Table) -> list[tuple[str, int]]:
    """Return the ``(session, t)`` keys of ``table``, sorted."""
    sessions = cast("list[str]", table["session"].to_pylist())
    times = cast("list[int]", table["t"].to_pylist())
    return sorted(zip(sessions, times, strict=True))


def reference(
    whole: pa.Table, windows: list[tuple[str, int, int]]
) -> list[tuple[str, int]]:
    """Return the keys of ``whole`` in a window of their session (``[low, high)``),
    evaluated here with numpy."""
    sessions = np.asarray(whole["session"].to_pylist(), dtype=object)
    times = np.asarray(whole["t"].to_numpy(), dtype=np.int64)
    mask = np.zeros(whole.num_rows, dtype=bool)
    for session, low, high in windows:
        mask |= (sessions == session) & (times >= low) & (times < high)
    return keys(whole.filter(pa.array(mask)))


def or_of(windows: list[tuple[str, int, int]]) -> Condition:
    """Return ``windows`` written as an or of ranges."""
    written: Condition | None = None
    for session, low, high in windows:
        window = (col("session") == session) & (col("t") >= low) & (col("t") < high)
        written = window if written is None else written | window
    assert written is not None
    return written


def timed_read(label: str, source: SpiralDBTableSource) -> pa.Table:
    """Read ``source``; print the seconds and the plan the read sent."""
    _PLANS.clear()
    start = time.perf_counter()
    table = source.as_table()
    took = time.perf_counter() - start
    plans = ", ".join(
        f"{'no key range' if n is None else f'{n} key ranges'}"
        f"{' + filter' if filtered else ''}"
        for n, filtered in _PLANS
    )
    say(f"{label}: {took:.2f} s, {table.num_rows:,} rows; plan: {plans}")
    return table


def check(label: str, got: pa.Table, expected: list[tuple[str, int]]) -> None:
    """Fail unless the read's keys are exactly ``expected``."""
    if keys(got) != expected:
        raise AssertionError(f"{label}: rows differ from the reference")
    say(f"  {label}: rows equal the reference ({len(expected):,})")


def main() -> None:
    """Build the table, run the checks and drop the table."""
    warnings.simplefilter("ignore")
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit("set PROBE_PROJECT to a test project for throwaway tables")
    name = f"windows_{uuid.uuid4().hex[:8]}"
    _SECRETS.extend([project_id, name])
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema([("session", pa.string()), ("t", pa.int64())])
    table = client.project(project_id).create_keyed_table(DATASET, name, key_schema)
    table_id = str(table.resource_id)
    _SECRETS.append(table_id)
    sys.stderr.write(f"CREATED {project_id}.{DATASET}.{name} id={table_id}\n")
    try:
        start = time.perf_counter()
        for s in range(SESSIONS):
            t = np.arange(ROWS, dtype=np.int64)
            table = table.append(
                pa.table(
                    {
                        "session": pa.array([f"s{s}"] * ROWS, pa.string()),
                        "t": pa.array(t),
                        "value": pa.array(t * 10 + s),
                    }
                )
            )
        say(
            f"table: key (session string, t int64), {SESSIONS} sessions x {ROWS:,} rows,"
            f" data value int64; {SESSIONS} appends in {time.perf_counter() - start:.1f} s"
        )
        record_plans()
        source = SpiralDBTableSource(
            project_id, name, dataset=DATASET, tag_only_columns=True
        )
        whole = timed_read("reference, no restriction", source)

        one_prefix = [("s0", 100, 200), ("s0", 5_000, 5_050), ("s0", 12_000, 12_500)]
        got = timed_read(
            "(a) in_ranges, 3 windows on one prefix",
            source.where(col("t").in_ranges(one_prefix, by="session", closed="left")),
        )
        check("(a)", got, reference(whole, one_prefix))

        per_prefix = [
            ("s0", 10, 20),
            ("s0", 900, 1_000),
            ("s1", 0, 5),
            ("s1", 7_000, 7_400),
            ("s2", 19_990, 20_000),
            ("s2", 3_000, 3_001),
        ]
        expected = reference(whole, per_prefix)
        by_membership = source.where(
            col("t").in_ranges(per_prefix, by="session", closed="left")
        )
        by_or = source.where(or_of(per_prefix))
        if by_or.condition != by_membership.condition:
            raise AssertionError("(b): the two spellings give different conditions")
        say(f"(b) conditions equal: {by_membership.condition.text()}")
        got_membership = timed_read("(b) in_ranges, windows per prefix", by_membership)
        check("(b) in_ranges", got_membership, expected)
        got_or = timed_read("(b) or of ranges, windows per prefix", by_or)
        check("(b) or", got_or, expected)

        connector_module._MAX_KEY_RANGES = 3  # pyright: ignore[reportPrivateUsage]
        got = timed_read("(c) in_ranges, cap forced to 3", by_membership)
        check("(c)", got, expected)
    except Exception:
        say(traceback.format_exc())
        raise
    finally:
        url = (
            f"{_service_address(client)}/v1/tables/"
            f"{urllib.parse.quote(table_id, safe='')}"
        )
        try:
            _http_drop_keyed_table(url, client._native.access_token())  # pyright: ignore[reportPrivateUsage]
            sys.stderr.write(f"DROPPED id={table_id}\n")
            say("table dropped")
        except Exception as exc:  # noqa: BLE001
            sys.stderr.write(f"DROP FAILED id={table_id}: {exc}\n")
            say(f"DROP FAILED: {type(exc).__name__}")


if __name__ == "__main__":
    main()
