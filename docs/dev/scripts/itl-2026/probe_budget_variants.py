"""Which reads of a deeply overlapping wide keyed table stay inside the budget (ITL-2026).

Builds the table of ``probe_bounded_reads.py`` (same environment variables; set
``PROBE_WRITES`` high enough that today's full read is refused) and tries, at one
snapshot:

* the full read with a small ``read_ahead_bytes``, with and without small ``batch_rows``;
* key-range pieces of one leading key value, and of one whole key;
* the full read with a filter every row passes, on a small non-key column;
* projections: keys and the small column; keys and the wide column.

The table is dropped at the end. Output passes through ``redact``.

Only standard output is redacted: standard error names the table each run creates
and drops (``CREATED``, ``DROPPED``), so a table left by a crash can be dropped by
hand. The committed outputs are standard output only.

Usage::

    uv run --extra spiraldb python docs/dev/scripts/itl-2026/probe_budget_variants.py
"""

from __future__ import annotations

import os
import sys
import time
import traceback
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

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
timed_read = base.timed_read


def lit(value: int) -> sp.Expression:
    """Return ``value`` as an int64 scan literal."""
    return sp.literal(value, pa.int64())


def pieces(table: Any, label: str, ranges: list[sp.KeyRange], **scan: Any) -> None:
    """Read each key range as its own scan and print one line for them all.

    Args:
        table: The SDK's keyed table.
        label: What the pieces are, for the line printed.
        ranges: The key ranges, one scan each.
        **scan: Further arguments of each scan.
    """
    start = time.perf_counter()
    rows = failures = largest = 0
    first_error = None
    for key_range in ranges:
        piece = 0
        try:
            for batch in table.scan(None, key_ranges=[key_range], **scan).to_reader():  # type: ignore[attr-defined]
                rows += batch.num_rows
                piece += batch.nbytes
        except Exception as exc:  # noqa: BLE001
            failures += 1
            first_error = first_error or f"{type(exc).__name__}: {exc}"
        largest = max(largest, piece)
    say(
        f"[{label}] pieces={len(ranges)} rows={rows} failed={failures} "
        f"largest_piece_bytes={largest:,} seconds={time.perf_counter() - start:.2f}"
        + (f" FIRST_ERROR={first_error}" if first_error else "")
    )


def main() -> None:
    """Build the table, take the measurements and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    dataset = "itl2026_probe"
    name = f"wide_{uuid.uuid4().hex[:8]}"
    base._SECRETS.extend([project_id, name])  # pyright: ignore[reportPrivateUsage]
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
    table = client.project(project_id).create_keyed_table(dataset, name, key_schema)
    table_id = str(table.resource_id)
    base._SECRETS.append(table_id)  # pyright: ignore[reportPrivateUsage]
    sys.stderr.write(f"CREATED {project_id}.{dataset}.{name} id={table_id}\n")
    try:
        total = base.A_VALUES * base.B_VALUES
        say(
            f"table: {base.A_VALUES} x {base.B_VALUES} = {total} rows of "
            f"{base.VALUE_BYTES:,} random bytes in {base.WRITES} overlapping writes"
        )
        start = time.perf_counter()
        for residue in range(base.WRITES):
            table = table.append(base.rows_for(residue, 1))
        say(f"writes: {time.perf_counter() - start:.1f} s")
        timed_read(
            "today's full read",
            lambda: table.scan(None, batch_rows=base.BATCH_ROWS).to_reader(),
        )
        for read_ahead in (64 * 2**20, 8 * 2**20):
            timed_read(
                f"full read, read_ahead_bytes={read_ahead:,}",
                lambda read_ahead=read_ahead: table.scan(
                    None, batch_rows=base.BATCH_ROWS, read_ahead_bytes=read_ahead
                ).to_reader(),
            )
        timed_read(
            "full read, read_ahead_bytes=8 MiB, batch_rows=1",
            lambda: table.scan(
                None, batch_rows=1, read_ahead_bytes=8 * 2**20
            ).to_reader(),
        )
        always = sp.gte(sp.column("gen"), lit(0))
        timed_read(
            "full read, filter gen >= 0 (every row passes)",
            lambda: table.scan(
                None, filter=always, batch_rows=base.BATCH_ROWS
            ).to_reader(),
        )
        timed_read(
            "projection a, b, gen",
            lambda: table.scan(
                ["a", "b", "gen"], batch_rows=base.BATCH_ROWS
            ).to_reader(),
        )
        timed_read(
            "projection a, b, v",
            lambda: table.scan(["a", "b", "v"], batch_rows=base.BATCH_ROWS).to_reader(),
        )
        one_a = [
            sp.KeyRange(sp.KeyBound((lit(a),), True), sp.KeyBound((lit(a),), True))
            for a in range(base.A_VALUES)
        ]
        pieces(table, "key-range pieces: one a each", one_a, batch_rows=base.BATCH_ROWS)
        pieces(
            table,
            "key-range pieces: one a each, filter gen >= 0",
            one_a,
            batch_rows=base.BATCH_ROWS,
            filter=always,
        )
        one_key = [
            sp.KeyRange(
                sp.KeyBound((lit(a), lit(b)), True), sp.KeyBound((lit(a), lit(b)), True)
            )
            for a in range(min(3, base.A_VALUES))
            for b in range(base.B_VALUES)
        ]
        pieces(
            table,
            "key-range pieces: one whole key each (first 3 a)",
            one_key,
            batch_rows=base.BATCH_ROWS,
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
