"""What N key ranges cost SpiralDB against one covering range plus a local check (ITL-2245).

Builds one throwaway keyed table in a test project, key ``(session string, t int64)``,
``SESSIONS`` sessions of ``ROWS_PER_SESSION`` consecutive ``t`` values each, data
``value int64`` and ``payload`` (``PAYLOAD_BYTES`` random bytes), written in disjoint
appends. Then, for each N, N windows of ``WINDOW`` rows (half-open ``[low, low +
WINDOW)``) spread evenly over one session's ``t`` values, and three reads of every column,
each repeated ``REPEATS`` times (median wall seconds reported):

* ``ranges``: one scan with N key ranges, one per window, no filter;
* ``cover``: one scan with one key range from the first window's low to the last window's
  high, then the exact window check on the client (numpy ``searchsorted``), included in
  the time;
* ``cover_filter``: as ``cover``, with the two covering bounds sent in the filter instead
  of a key range (the fallback of the spec, section 4.1, when ``t`` is not a key column
  after the prefix; it scans the whole session's key range).

Every read checks that the rows kept equal the windows' rows. The table is dropped at the
end, also after a failure. Standard output is redacted (no project, table name or id);
standard error names the table created and dropped, so a table left by a crash can be
dropped by hand. Only standard output is committed, as ``probe_key_range_count.out``.

Usage (from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``)::

    uv run --extra spiraldb python docs/dev/scripts/itl-2245/probe_key_range_count.py
"""

from __future__ import annotations

import os
import statistics
import sys
import time
import traceback
import urllib.parse
import uuid
from collections.abc import Callable
from typing import Any

import numpy as np
import numpy.typing as npt
import pyarrow as pa

from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in

import spiral as sp  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install

SESSIONS = int(os.environ.get("PROBE_SESSIONS", "2"))
ROWS_PER_SESSION = int(os.environ.get("PROBE_ROWS", "500000"))
PAYLOAD_BYTES = int(os.environ.get("PROBE_PAYLOAD_BYTES", "64"))
APPEND_ROWS = int(os.environ.get("PROBE_APPEND_ROWS", "100000"))
WINDOW = int(os.environ.get("PROBE_WINDOW", "50"))
COUNTS = [int(n) for n in os.environ.get("PROBE_N", "10,100,1000,4000").split(",")]
REPEATS = int(os.environ.get("PROBE_REPEATS", "3"))
BATCH_ROWS = 8_192

_SECRETS: list[str] = []


def redact(text: str) -> str:
    """Return ``text`` with every identifier of the table replaced by ``<redacted>``."""
    for secret in _SECRETS:
        if secret:
            text = text.replace(secret, "<redacted>")
    return text


def say(*parts: object) -> None:
    """Print ``parts``, joined by spaces, redacted, to standard output."""
    print(redact(" ".join(str(p) for p in parts)), flush=True)


def session_name(index: int) -> str:
    """Return the key value of session ``index``."""
    return f"s{index:02d}"


def rows(session: int, start: int, stop: int, rng: np.random.Generator) -> pa.Table:
    """Return the rows of ``session`` with ``t`` in ``[start, stop)``."""
    count = stop - start
    payload = rng.bytes(count * PAYLOAD_BYTES)
    return pa.table(
        {
            "session": pa.array([session_name(session)] * count, pa.string()),
            "t": pa.array(np.arange(start, stop, dtype=np.int64)),
            "value": pa.array(np.arange(start, stop, dtype=np.int64) * 3),
            "payload": pa.array(
                [
                    payload[i * PAYLOAD_BYTES : (i + 1) * PAYLOAD_BYTES]
                    for i in range(count)
                ],
                pa.binary(),
            ),
        }
    )


def windows(n: int) -> list[tuple[int, int]]:
    """Return ``n`` half-open windows of ``WINDOW`` rows spread evenly over a session."""
    step = ROWS_PER_SESSION // n
    if step < WINDOW:
        raise SystemExit(f"{n} windows of {WINDOW} rows do not fit one session")
    return [(i * step, i * step + WINDOW) for i in range(n)]


def s_lit(value: str) -> Any:
    """Return ``value`` as a string scan literal."""
    return sp.literal(value, pa.string())


def i_lit(value: int) -> Any:
    """Return ``value`` as an int64 scan literal."""
    return sp.literal(value, pa.int64())


def window_mask(
    t: npt.NDArray[np.int64], spans: list[tuple[int, int]]
) -> npt.NDArray[np.bool_]:
    """Return where ``t`` lies in one of the sorted, disjoint half-open ``spans``."""
    lows = np.array([low for low, _ in spans], dtype=np.int64)
    highs = np.array([high for _, high in spans], dtype=np.int64)
    index = np.searchsorted(lows, t, side="right") - 1
    inside = index >= 0
    clipped = np.where(inside, index, 0)
    return inside & (t < highs[clipped])


def read(
    table: Any,
    key_ranges: list[Any] | None,
    predicate: Any,
    keep: Callable[[pa.RecordBatch], pa.RecordBatch] | None,
) -> tuple[float, int, int]:
    """Read every column; return wall seconds, rows transferred and rows kept."""
    start = time.perf_counter()
    transferred = 0
    kept = 0
    kwargs: dict[str, Any] = {"batch_rows": BATCH_ROWS}
    if key_ranges is not None:
        kwargs["key_ranges"] = key_ranges
    if predicate is not None:
        kwargs["filter"] = predicate
    for batch in table.scan(None, **kwargs).to_reader():
        transferred += batch.num_rows
        if keep is not None:
            batch = keep(batch)
        kept += batch.num_rows
    return time.perf_counter() - start, transferred, kept


def checker(spans: list[tuple[int, int]]) -> Callable[[pa.RecordBatch], pa.RecordBatch]:
    """Return the exact window check of one batch."""

    def keep(batch: pa.RecordBatch) -> pa.RecordBatch:
        t = batch.column(batch.schema.get_field_index("t")).to_numpy()
        return batch.filter(pa.array(window_mask(t, spans)))

    return keep


def measure(
    label: str, run: Callable[[], tuple[float, int, int]], expected: int
) -> str:
    """Run ``run`` ``REPEATS`` times; return its median seconds and row counts."""
    seconds: list[float] = []
    transferred = kept = 0
    for _ in range(REPEATS):
        took, transferred, kept = run()
        if kept != expected:
            raise AssertionError(f"{label}: kept {kept} rows, expected {expected}")
        seconds.append(took)
    return (
        f"{label}: median {statistics.median(seconds):7.2f} s "
        f"(min {min(seconds):.2f}, max {max(seconds):.2f}), "
        f"transferred {transferred:,}, kept {kept:,}"
    )


def main() -> None:
    """Build the table, measure each N and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    name = f"ranges_{uuid.uuid4().hex[:8]}"
    _SECRETS.extend([project_id, name])
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema([("session", pa.string()), ("t", pa.int64())])
    table = client.project(project_id).create_keyed_table(
        "itl2245_probe", name, key_schema
    )
    table_id = str(table.resource_id)
    _SECRETS.append(table_id)
    sys.stderr.write(f"CREATED {project_id}.itl2245_probe.{name} id={table_id}\n")
    try:
        rng = np.random.default_rng(2245)
        start = time.perf_counter()
        appends = 0
        for session in range(SESSIONS):
            for low in range(0, ROWS_PER_SESSION, APPEND_ROWS):
                high = min(low + APPEND_ROWS, ROWS_PER_SESSION)
                table = table.append(rows(session, low, high, rng))
                appends += 1
        say(
            f"table: key (session string, t int64), {SESSIONS} sessions x "
            f"{ROWS_PER_SESSION:,} rows, data value int64 + payload "
            f"{PAYLOAD_BYTES} bytes; {appends} disjoint appends in "
            f"{time.perf_counter() - start:.1f} s"
        )
        session = s_lit(session_name(0))
        whole = sp.KeyRange(
            sp.KeyBound((session,), True), sp.KeyBound((session,), True)
        )
        took, transferred, _ = read(table, [whole], None, None)
        say(f"one whole session, one key range: {took:.2f} s, {transferred:,} rows")
        say(f"windows of {WINDOW} rows, half-open, spread evenly; {REPEATS} repeats")
        for n in COUNTS:
            spans = windows(n)
            expected = n * WINDOW
            ranges = [
                sp.KeyRange(
                    sp.KeyBound((session, i_lit(low)), True),
                    sp.KeyBound((session, i_lit(high)), False),
                )
                for low, high in spans
            ]
            cover = sp.KeyRange(
                sp.KeyBound((session, i_lit(spans[0][0])), True),
                sp.KeyBound((session, i_lit(spans[-1][1])), False),
            )
            bounds = sp.and_(
                sp.gte(sp.column("t"), i_lit(spans[0][0])),
                sp.lt(sp.column("t"), i_lit(spans[-1][1])),
            )
            say(f"N={n} ({expected:,} rows in windows)")
            say(
                "  "
                + measure(
                    "ranges      ",
                    lambda r=ranges: read(table, r, None, None),
                    expected,
                )
            )
            say(
                "  "
                + measure(
                    "cover       ",
                    lambda c=cover, w=spans: read(table, [c], None, checker(w)),
                    expected,
                )
            )
            say(
                "  "
                + measure(
                    "cover_filter",
                    lambda b=bounds, w=spans: read(table, [whole], b, checker(w)),
                    expected,
                )
            )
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
