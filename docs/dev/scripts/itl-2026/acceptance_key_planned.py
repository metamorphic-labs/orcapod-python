"""Live acceptance of the key-planned read of a SpiralDB keyed table (ITL-2026).

Builds one throwaway keyed table in a test project, shaped like the tables the
fallback is for: a key ``(version string, probe int64, unit int64)`` whose leading
column holds a few hash-like values, each probe under exactly one of them, and one
wide binary column of incompressible bytes, written in overlapping writes (``LAYOUT``:
write ``w`` holds the probes, or the units, equal to ``w`` modulo ``WRITES``, so every
write spans the whole key range).
Then, all at the table's latest version:

1. a key-only scan, for the row count;
2. the read Orcapod made before ITL-2026, with the SDK directly: one scan of every
   column (expected: refused for SpiralDB's request memory budget);
3. ``SpiralDBTableSource.as_table()``: the first read, refused and recovered;
4. the same through a second source object, the table already marked;
5. a restriction on the non-leading key column ``probe``, first with no mark
   (one scan first), then with the table marked.

Every line printed passes through ``redact`` (no project, dataset, table name or id).
The table is dropped at the end, also after a failure, and the drop is checked.

Only standard output is redacted: standard error names the table each run creates
and drops (``CREATED``, ``DROPPED``), so a table left by a crash can be dropped by
hand. The committed outputs are standard output only.

Usage (from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``)::

    uv run --extra spiraldb python docs/dev/scripts/itl-2026/acceptance_key_planned.py
"""

from __future__ import annotations

import logging
import os
import resource
import sys
import time
import traceback
import urllib.parse
import uuid
from collections.abc import Callable
from typing import Any, cast

import pyarrow as pa
import spiral as sp  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install

from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
)
from orcapod.databases.spiraldb_keyed.key_planned import (
    forget_key_planned_tables,
    key_planned_piece_rows,
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in
from orcapod.sources import SpiralDBTableSource

HASHES = int(os.environ.get("PROBE_HASHES", "2"))
PROBES_PER_HASH = int(os.environ.get("PROBE_PROBES", "10"))
UNITS = int(os.environ.get("PROBE_UNITS", "60"))
VALUE_BYTES = int(os.environ.get("PROBE_VALUE_BYTES", str(1024 * 1024)))
WRITES = int(os.environ.get("PROBE_WRITES", "12"))
SELECTIVE_PROBE = PROBES_PER_HASH + 3  # under the second hash only
# "probe": write w holds the probes with probe % WRITES == w (each write spans the
# whole key range, one probe's keys in one write); "unit": write w holds the units
# with unit % WRITES == w (every few consecutive keys in different writes: the worst
# case, measured in Phase 1 run 4).
LAYOUT = os.environ.get("PROBE_LAYOUT", "probe")

_SECRETS: list[str] = []
# Every check that failed; the script exits with status 1 after cleanup when any did.
_FAILURES: list[str] = []


def redact(text: str) -> str:
    """Return ``text`` with every identifier of the table replaced by ``<redacted>``."""
    for secret in _SECRETS:
        if secret:
            text = text.replace(secret, "<redacted>")
    return text


def say(*parts: object) -> None:
    """Print ``parts``, joined by spaces, redacted, to standard output."""
    print(redact(" ".join(str(p) for p in parts)), flush=True)


class _Say(logging.Handler):
    """Prints Orcapod's log records through ``say``."""

    def emit(self, record: logging.LogRecord) -> None:
        say(f"  log {record.levelname}: {record.getMessage()}")


def rss_mib() -> float:
    """Return this process's peak resident memory in MiB."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def hash_of(index: int) -> str:
    """Return the hash-like ``version`` value number ``index``."""
    return f"{index:02d}" + "ab" * 15  # a 32-character hash-like text


def rows_for(write: int) -> pa.Table:
    """Return the rows the write ``write`` holds (``LAYOUT``)."""
    versions, probes, units = [], [], []
    for h in range(HASHES):
        for p in range(PROBES_PER_HASH):
            for unit in range(UNITS):
                probe = h * PROBES_PER_HASH + p
                if (probe if LAYOUT == "probe" else unit) % WRITES == write:
                    versions.append(hash_of(h))
                    probes.append(h * PROBES_PER_HASH + p)
                    units.append(unit)
    return pa.table(
        {
            "version": pa.array(versions, pa.string()),
            "probe": pa.array(probes, pa.int64()),
            "unit": pa.array(units, pa.int64()),
            "gen": pa.array([write] * len(units), pa.int64()),
            "v": pa.array([os.urandom(VALUE_BYTES) for _ in units], pa.large_binary()),
        }
    )


class _Instruments:
    """Counts the pieces read and the largest batch prepared (the bytes per request
    handed to Orcapod at once)."""

    def __init__(self) -> None:
        self.pieces = 0
        self.largest = 0
        table_class: Any = connector_module.SpiralDBTable
        reading_class: Any = connector_module._Reading  # pyright: ignore[reportPrivateUsage]
        self._piece_batches = table_class._piece_batches
        self._prepare = reading_class.prepare
        instruments = self

        def piece_batches(table: Any, *args: Any, **kwargs: Any) -> Any:
            instruments.pieces += 1
            return instruments._piece_batches(table, *args, **kwargs)

        def prepare(reading: Any, batch: pa.RecordBatch, **kwargs: Any) -> Any:
            instruments.largest = max(instruments.largest, batch.nbytes)
            return instruments._prepare(reading, batch, **kwargs)

        table_class._piece_batches = piece_batches
        reading_class.prepare = prepare

    def reset(self) -> None:
        self.pieces = 0
        self.largest = 0


def timed(
    label: str,
    run: Callable[[], pa.Table],
    instruments: _Instruments,
    *,
    expect_error: bool = False,
) -> Any:
    """Run one read, timing it, and print one line about it.

    Args:
        label: What the read is, for the line printed.
        run: The read; returns the rows read.
        instruments: Counts the pieces and the largest batch.
        expect_error: Whether the read is expected to fail; a read that fails
            otherwise is recorded in ``_FAILURES``.

    Returns:
        The rows read, or ``None`` when the read failed.
    """
    instruments.reset()
    start = time.perf_counter()
    error = None
    table = None
    try:
        table = run()
    except Exception as exc:  # noqa: BLE001 - acceptance reports every failure
        error = f"{type(exc).__name__}: {exc}"
    seconds = time.perf_counter() - start
    rows = 0 if table is None else table.num_rows
    say(
        f"[{label}] rows={rows} seconds={seconds:.2f} pieces={instruments.pieces} "
        f"largest_batch={instruments.largest:,} peak_rss_mib={rss_mib():.0f}"
        + (f" ERROR={error}" if error else "")
    )
    if error is not None and not expect_error:
        _FAILURES.append(f"{label}: {error}")
    return table


def expected_keys(probe: int | None = None) -> list[tuple[str, int, int]]:
    """Return the keys a read must give, in key order: every key, or those of ``probe``."""
    return sorted(
        (hash_of(h), h * PROBES_PER_HASH + p, unit)
        for h in range(HASHES)
        for p in range(PROBES_PER_HASH)
        for unit in range(UNITS)
        if probe is None or h * PROBES_PER_HASH + p == probe
    )


def check_rows(table: pa.Table | None, expected: list[tuple[str, int, int]]) -> None:
    """Print and check the rows of a read: exactly the expected keys, in key order, and
    the write of each value; a failed check is recorded in ``_FAILURES``.

    Args:
        table: The rows read; ``None`` when the read failed (already recorded).
        expected: The keys the read must give, in key order (``expected_keys``).
    """
    if table is None:
        return
    keys = list(
        zip(
            table["version"].to_pylist(),
            table["probe"].to_pylist(),
            table["unit"].to_pylist(),
            strict=True,
        )
    )
    gens = cast("list[int]", table["gen"].to_pylist())
    units = cast("list[int]", table["unit"].to_pylist())
    probes = cast("list[int]", table["probe"].to_pylist())
    written = probes if LAYOUT == "probe" else units
    gens_match = all(g == w % WRITES for g, w in zip(gens, written, strict=True))
    say(
        f"  rows={len(keys)} expected={len(expected)} distinct_keys={len(set(keys))} "
        f"key_order={keys == sorted(keys)} keys_match={keys == expected} "
        f"gen_matches_write={gens_match}"
    )
    if not (keys == expected and gens_match):
        _FAILURES.append(
            f"rows of a read: {len(keys)} keys, not the {len(expected)} expected"
        )


def raw_read(table: Any, columns: list[str] | None) -> pa.Table:
    """Read ``columns`` of the SDK's keyed table with one scan, as Orcapod did before."""
    batches = list(table.scan(columns, batch_rows=8_192).to_reader())
    return pa.Table.from_batches(batches)


def main() -> None:
    """Build the table, take the measurements and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    dataset = "itl2026_probe"
    name = f"keyplanned_{uuid.uuid4().hex[:8]}"
    _SECRETS.extend([project_id, dataset, name])
    handler = _Say()
    orcapod_log = logging.getLogger("orcapod.databases.spiraldb_keyed.connector")
    orcapod_log.addHandler(handler)
    orcapod_log.setLevel(logging.INFO)
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema(
        [("version", pa.string()), ("probe", pa.int64()), ("unit", pa.int64())]
    )
    table = client.project(project_id).create_keyed_table(dataset, name, key_schema)
    table_id = str(table.resource_id)
    _SECRETS.append(table_id)
    sys.stderr.write(f"CREATED {project_id}.{dataset}.{name} id={table_id}\n")
    instruments = _Instruments()
    total = HASHES * PROBES_PER_HASH * UNITS
    try:
        say(
            f"table: key (version string, probe int64, unit int64), {HASHES} versions x "
            f"{PROBES_PER_HASH} probes each x {UNITS} units = {total} rows, v = "
            f"{VALUE_BYTES:,} random bytes, about {total * VALUE_BYTES / 2**20:.0f} MiB "
            f"of values, written in {WRITES} overlapping writes, layout {LAYOUT}"
        )
        for write in range(WRITES):
            start = time.perf_counter()
            table = table.append(rows_for(write))
            say(f"write {write + 1}: {time.perf_counter() - start:.1f} s")

        timed(
            "1. key-only scan (SDK)",
            lambda: raw_read(table, ["version", "probe", "unit"]),
            instruments,
        )
        timed(
            "2. one scan of every column (SDK; the read before ITL-2026)",
            lambda: raw_read(table, None),
            instruments,
            expect_error=True,
        )

        def source(**kwargs: Any) -> SpiralDBTableSource:
            return SpiralDBTableSource(project_id, name, dataset=dataset, **kwargs)

        forget_key_planned_tables()
        first = timed(
            "3. Orcapod as_table(), first read (one scan refused, then pieces)",
            lambda: source().as_table(),
            instruments,
        )
        check_rows(first, expected_keys())
        say(f"  piece size after the first read: {key_planned_piece_rows(table_id)}")
        del first
        second = timed(
            "4. Orcapod as_table(), second source object (table marked)",
            lambda: source().as_table(),
            instruments,
        )
        check_rows(second, expected_keys())
        del second

        forget_key_planned_tables()
        restricted = timed(
            f"5a. Orcapod where(probe={SELECTIVE_PROBE}), no mark (one scan first)",
            lambda: source().where(probe=SELECTIVE_PROBE).as_table(),
            instruments,
        )
        check_rows(restricted, expected_keys(SELECTIVE_PROBE))
        say(f"  marked after 5a: {key_planned_piece_rows(table_id) is not None}")
        forget_key_planned_tables()
        connector_module.mark_key_planned(table_id)
        restricted = timed(
            f"5b. Orcapod where(probe={SELECTIVE_PROBE}), table marked",
            lambda: source().where(probe=SELECTIVE_PROBE).as_table(),
            instruments,
        )
        check_rows(restricted, expected_keys(SELECTIVE_PROBE))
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
        except Exception as exc:  # noqa: BLE001
            sys.stderr.write(f"DROP FAILED id={table_id}: {exc}\n")
            say(f"DROP FAILED: {type(exc).__name__}")
        else:
            try:
                client.keyed_table_by_id(table_id)
                gone = False
            except Exception:  # noqa: BLE001 - any failure to open it means it is gone
                gone = True
            sys.stderr.write(f"DROPPED id={table_id} gone={gone}\n")
            say(f"table dropped, open by id fails: {gone}")


if __name__ == "__main__":
    main()
    if _FAILURES:
        say("FAILED CHECKS: " + "; ".join(_FAILURES))
        sys.exit(1)
