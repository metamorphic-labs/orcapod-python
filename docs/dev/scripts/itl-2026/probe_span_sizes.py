"""How many overlapping writes one key-range piece may touch inside the budget (ITL-2026).

Builds the table of ``probe_bounded_reads.py`` (same environment variables). Each write
``w`` holds the keys whose ``b % WRITES == w``, so a range of ``k`` consecutive ``b``
values under one ``a`` touches ``min(k, WRITES)`` writes (fragments) and returns ``k`` rows. Reads
such pieces for several ``k`` and prints, per ``k``, the pieces refused by the request
budget. The table is dropped at the end. Output passes through ``redact``.

Only standard output is redacted: standard error names the table each run creates
and drops (``CREATED``, ``DROPPED``), so a table left by a crash can be dropped by
hand. The committed outputs are standard output only.

Usage::

    uv run --extra spiraldb python docs/dev/scripts/itl-2026/probe_span_sizes.py
"""

from __future__ import annotations

import os
import sys
import time
import traceback
import urllib.parse
import uuid
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent))

import probe_bounded_reads as base  # noqa: E402  # pyright: ignore[reportImplicitRelativeImport]  # run as a script beside it
import spiral as sp  # noqa: E402  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install
from orcapod.databases.spiraldb_keyed.connector import (  # noqa: E402
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in  # noqa: E402

say = base.say
SPANS = [int(k) for k in os.environ.get("PROBE_SPANS", "1,2,3,4,5,6,8,12").split(",")]
PIECES_PER_SPAN = int(os.environ.get("PROBE_PIECES", "3"))


def lit(value: int) -> sp.Expression:
    """Return ``value`` as an int64 scan literal."""
    return sp.literal(value, pa.int64())


def main() -> None:
    """Build the table, read pieces of each span and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    name = f"wide_{uuid.uuid4().hex[:8]}"
    base._SECRETS.extend([project_id, name])  # pyright: ignore[reportPrivateUsage]
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
    table = client.project(project_id).create_keyed_table(
        "itl2026_probe", name, key_schema
    )
    table_id = str(table.resource_id)
    base._SECRETS.append(table_id)  # pyright: ignore[reportPrivateUsage]
    sys.stderr.write(f"CREATED {project_id}.itl2026_probe.{name} id={table_id}\n")
    try:
        say(
            f"table: {base.A_VALUES} x {base.B_VALUES} rows of {base.VALUE_BYTES:,} "
            f"random bytes in {base.WRITES} overlapping writes "
            f"({base.A_VALUES * base.B_VALUES // base.WRITES} rows per write)"
        )
        start = time.perf_counter()
        for residue in range(base.WRITES):
            table = table.append(base.rows_for(residue, 1))
        say(f"writes: {time.perf_counter() - start:.1f} s")
        for k in SPANS:
            refused = 0
            rows = 0
            seconds: list[float] = []
            for piece in range(PIECES_PER_SPAN):
                a = piece % base.A_VALUES
                b0 = 0
                key_range = sp.KeyRange(
                    sp.KeyBound((lit(a), lit(b0)), True),
                    sp.KeyBound((lit(a), lit(b0 + k - 1)), True),
                )
                t0 = time.perf_counter()
                try:
                    for batch in table.scan(
                        None, key_ranges=[key_range], batch_rows=base.BATCH_ROWS
                    ).to_reader():
                        rows += batch.num_rows
                except Exception as exc:  # noqa: BLE001
                    refused += 1
                    if "BudgetExceeded" not in str(exc):
                        say(f"    k={k}: other error {type(exc).__name__}")
                seconds.append(time.perf_counter() - t0)
            # The distinct writes the range touches (one with the disjoint layout).
            writes = 1 if base.LAYOUT == "disjoint" else min(k, base.WRITES)
            say(
                f"[span k={k}: {writes} writes, {k} rows, about {k * base.VALUE_BYTES / 2**20:.0f} "
                f"MiB returned] pieces={PIECES_PER_SPAN} refused={refused} rows={rows} "
                f"seconds_per_piece={sum(seconds) / len(seconds):.2f}"
            )
    except Exception:
        say(traceback.format_exc())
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
