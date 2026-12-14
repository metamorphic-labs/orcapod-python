"""Measure how SpiralDB's per-request budget meets a scan of a wide keyed table (ITL-2026).

Builds one throwaway keyed table in a test project, with a two-column key ``(a, b)``
(int64) and one wide binary column of incompressible bytes, written in several
overlapping writes plus an upsert, so the table is larger than the 512 MiB budget of
one request. Then, all at the same snapshot:

* (a) the read Orcapod makes today: one ``KeyedTable.scan`` with ``batch_rows=8192``
  and no ``read_ahead_bytes``, read through ``to_reader()``; whole and filtered on the
  non-leading key column ``b``;
* (b) the same read with a small ``read_ahead_bytes`` and ``batch_rows``;
* (c) ``Scan.splits()`` and ``Scan.read_work``: every item in one call, then one call
  per item;
* (d) whether the rows of consecutive splits come in key order, whether two splits
  hold one key, and whether an upserted key comes back once with its latest value;
* a key-only read, for the row count.

The table is dropped at the end, also after a failure. Every printed line passes
through ``redact``, which removes the project, the dataset, the table name and id.

Only standard output is redacted: standard error names the table each run creates
and drops (``CREATED``, ``DROPPED``), so a table left by a crash can be dropped by
hand. The committed outputs are standard output only.

Usage (from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``)::

    uv run --extra spiraldb python docs/dev/scripts/itl-2026/probe_bounded_reads.py
"""

from __future__ import annotations

import os
import resource
import sys
import time
import traceback
import urllib.parse
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in

import spiral as sp  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install

A_VALUES = int(os.environ.get("PROBE_A", "70"))
B_VALUES = int(os.environ.get("PROBE_B", "40"))
VALUE_BYTES = int(os.environ.get("PROBE_VALUE_BYTES", str(256 * 1024)))
WRITES = int(os.environ.get("PROBE_WRITES", "3"))
SKIP_SLOW = os.environ.get("PROBE_SKIP_SLOW") == "1"
# "overlapping": write w holds the keys with b % WRITES == w (every write spans the
# key range); "disjoint": write w holds one contiguous run of a values.
LAYOUT = os.environ.get("PROBE_LAYOUT", "overlapping")
UPSERT = os.environ.get("PROBE_UPSERT", "1") == "1"
BATCH_ROWS = 8_192
SMALL_READ_AHEAD = 32 * 1024 * 1024
SMALL_BATCH_ROWS = 16
UPSERT_A = min(10, A_VALUES - 1)
CHUNKS = int(os.environ.get("PROBE_CHUNKS", "10"))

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


def rss_mib() -> float:
    """Return this process's peak resident memory in MiB."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def rows_for(b_residue: int, generation: int) -> pa.Table:
    """Return the rows one write holds.

    Args:
        b_residue: The write's index: with ``LAYOUT`` ``"overlapping"`` the keys with
            ``b % WRITES`` equal to it, with ``"disjoint"`` its run of ``a`` values.
        generation: The ``gen`` value of every row.
    """
    a, b, gen = [], [], []
    for ai in range(A_VALUES):
        for bi in range(B_VALUES):
            if LAYOUT == "disjoint":
                mine = ai * WRITES // A_VALUES == b_residue
            else:
                mine = bi % WRITES == b_residue
            if mine:
                a.append(ai)
                b.append(bi)
                gen.append(generation)
    values = [os.urandom(VALUE_BYTES) for _ in a]
    return pa.table(
        {
            "a": pa.array(a, pa.int64()),
            "b": pa.array(b, pa.int64()),
            "gen": pa.array(gen, pa.int64()),
            "v": pa.array(values, pa.large_binary()),
        }
    )


def timed_read(label: str, make_reader: Any) -> dict[str, Any]:
    """Read every batch of one reader, timing it, and print one line about it.

    A failure is reported with the rows read before it, never raised.

    Args:
        label: What the read is, for the line printed.
        make_reader: Called with no argument; returns an iterable of record batches.

    Returns:
        The rows read, the seconds taken and the error text (``None`` for none).
    """
    start = time.perf_counter()
    rows = 0
    returned = 0
    largest = 0
    error = None
    try:
        reader = make_reader()
        for batch in reader:
            rows += batch.num_rows
            returned += batch.nbytes
            largest = max(largest, batch.nbytes)
    except Exception as exc:  # noqa: BLE001 - a probe reports every failure
        error = f"{type(exc).__name__}: {exc}"
    seconds = time.perf_counter() - start
    say(
        f"[{label}] rows={rows} returned_bytes={returned:,} largest_batch={largest:,} "
        f"seconds={seconds:.2f} peak_rss_mib={rss_mib():.0f}"
        + (f" ERROR={error}" if error else "")
    )
    return {"rows": rows, "seconds": seconds, "error": error}


def main() -> None:
    """Build the table, take the measurements and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    dataset = "itl2026_probe"
    name = f"wide_{uuid.uuid4().hex[:8]}"
    _SECRETS.extend([project_id, name])
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
    table = client.project(project_id).create_keyed_table(dataset, name, key_schema)
    table_id = str(table.resource_id)
    _SECRETS.append(table_id)
    sys.stderr.write(f"CREATED {project_id}.{dataset}.{name} id={table_id}\n")
    try:
        total = A_VALUES * B_VALUES
        say(
            f"table: key (a int64, b int64), {A_VALUES} x {B_VALUES} = {total} rows, "
            f"v = {VALUE_BYTES:,} random bytes, about {total * VALUE_BYTES / 2**20:.0f} "
            f"MiB of values, written in {WRITES} {LAYOUT} writes"
            + (" plus one upsert" if UPSERT else "")
        )
        for residue in range(WRITES):
            start = time.perf_counter()
            table = table.append(rows_for(residue, 1))
            say(f"write {residue + 1}: {time.perf_counter() - start:.1f} s")
        # Upsert: every b of a == UPSERT_A again, with generation 2.
        if not UPSERT:
            say("no upsert write")
        a = [UPSERT_A] * B_VALUES
        b = list(range(B_VALUES))
        upsert = pa.table(
            {
                "a": pa.array(a, pa.int64()),
                "b": pa.array(b, pa.int64()),
                "gen": pa.array([2] * B_VALUES, pa.int64()),
                "v": pa.array([os.urandom(VALUE_BYTES) for _ in a], pa.large_binary()),
            }
        )
        start = time.perf_counter()
        if UPSERT:
            table = table.append(upsert)
            say(f"upsert write: {time.perf_counter() - start:.1f} s")
        say(f"snapshot version_id={table.version_id}")

        # Key-only count.
        timed_read(
            "key-only count, today's call",
            lambda: table.scan(["a"], batch_rows=BATCH_ROWS).to_reader(),
        )
        not_leading = sp.eq(sp.column("b"), sp.literal(7, pa.int64()))

        # (a) today's read.
        timed_read(
            "(a) full read, today's call",
            lambda: table.scan(None, batch_rows=BATCH_ROWS).to_reader(),
        )
        timed_read(
            "(a) filter b == 7, today's call",
            lambda: table.scan(
                None, filter=not_leading, batch_rows=BATCH_ROWS
            ).to_reader(),
        )
        # (b) read-ahead and batch rows only.
        if not SKIP_SLOW:
            timed_read(
                f"(b) full read, read_ahead_bytes={SMALL_READ_AHEAD:,} batch_rows={SMALL_BATCH_ROWS}",
                lambda: table.scan(
                    None, batch_rows=SMALL_BATCH_ROWS, read_ahead_bytes=SMALL_READ_AHEAD
                ).to_reader(),
            )
        timed_read(
            f"(b) filter b == 7, read_ahead_bytes={SMALL_READ_AHEAD:,} batch_rows={SMALL_BATCH_ROWS}",
            lambda: table.scan(
                None,
                filter=not_leading,
                batch_rows=SMALL_BATCH_ROWS,
                read_ahead_bytes=SMALL_READ_AHEAD,
            ).to_reader(),
        )

        # Key-range pieces: one scan per range of the leading key column, all at
        # this snapshot (the handle is one version).
        for label, flt in (("full", None), ("filter b == 7", not_leading)):
            start = time.perf_counter()
            rows = 0
            largest = 0
            failures = 0
            step = -(-A_VALUES // CHUNKS)
            for lo in range(0, A_VALUES, step):
                hi = lo + step
                key_range = sp.KeyRange(
                    sp.KeyBound((sp.literal(lo, pa.int64()),), True),
                    sp.KeyBound((sp.literal(hi, pa.int64()),), False),
                )
                piece_bytes = 0
                try:
                    reader = table.scan(
                        None, filter=flt, batch_rows=BATCH_ROWS, key_ranges=[key_range]
                    ).to_reader()
                    for batch in reader:
                        rows += batch.num_rows
                        piece_bytes += batch.nbytes
                except Exception as exc:  # noqa: BLE001
                    failures += 1
                    say(f"    range [{lo}, {hi}): ERROR {type(exc).__name__}: {exc}")
                largest = max(largest, piece_bytes)
            say(
                f"[key-range pieces, {label}, {CHUNKS} ranges of a] rows={rows} "
                f"failed={failures} largest_piece_bytes={largest:,} "
                f"seconds={time.perf_counter() - start:.2f} peak_rss_mib={rss_mib():.0f}"
            )

        # (c) splits and read_work.
        for label, flt in (("full", None), ("filter b == 7", not_leading)):
            start = time.perf_counter()
            scan = table.scan(None, filter=flt, batch_rows=BATCH_ROWS)
            splits = scan.splits()
            planned = time.perf_counter() - start
            say(
                f"(c) {label}: version_id={scan.version_id} planning_s={planned:.2f} "
                f"splits={len(splits)} planning_time={scan.planning_time}"
            )
            for i, split in enumerate(splits):
                bounds = split.column_bounds or {}
                say(
                    f"    split {i}: rows {split.start}..{split.end} est_rows="
                    f"{split.estimated_rows} est_bytes={split.estimated_bytes} "
                    f"fragment={split.fragment_id is not None} bounds="
                    + ",".join(f"{k}:{v}" for k, v in sorted(bounds.items()))
                )
            items = scan.stripe_splits()
            say(f"    work items: {len(items)}")
            timed_read(
                f"(c) {label}: read_work, all items in one call",
                lambda scan=scan, items=items: (b for b, _, _ in scan.read_work(items)),
            )
            per_item: list[pa.Table] = []
            start = time.perf_counter()
            failures = 0
            for i, item in enumerate(items):
                t0 = time.perf_counter()
                try:
                    batches = [b for b, _, _ in scan.read_work([item])]
                except Exception as exc:  # noqa: BLE001
                    failures += 1
                    say(f"    item {i}: ERROR {type(exc).__name__}: {exc}")
                    continue
                piece = pa.Table.from_batches(batches, schema=scan.schema())
                per_item.append(piece.select(["a", "b", "gen"]))
                say(
                    f"    item {i}: rows={piece.num_rows} bytes={piece.nbytes:,} "
                    f"seconds={time.perf_counter() - t0:.2f}"
                )
            say(
                f"(c) {label}: one read_work call per item: {len(items)} calls, "
                f"{failures} failed, seconds={time.perf_counter() - start:.2f} "
                f"peak_rss_mib={rss_mib():.0f}"
            )
            if label == "full" and per_item:
                # (d) order across splits, repeated keys, the upserted keys.
                keys = pa.concat_tables(per_item)
                a_list = keys["a"].to_pylist()
                b_list = keys["b"].to_pylist()
                pairs = list(zip(a_list, b_list, strict=True))
                ordered = all(pairs[i] < pairs[i + 1] for i in range(len(pairs) - 1))
                repeated = len(pairs) - len(set(pairs))
                upserted = keys.filter(
                    pc.equal(keys["a"], pa.scalar(UPSERT_A, pa.int64()))
                )
                gens = sorted(
                    {int(g) for g in upserted["gen"].to_pylist() if g is not None}
                )
                say(
                    f"(d) rows over all items={len(pairs)}, distinct keys="
                    f"{len(set(pairs))}, repeated={repeated}, strictly key ordered "
                    f"across items={ordered}, rows of the upserted a: {upserted.num_rows} "
                    f"with generations {gens}"
                )
                for i, piece in enumerate(per_item):
                    if piece.num_rows:
                        first = (piece["a"][0].as_py(), piece["b"][0].as_py())
                        last = (piece["a"][-1].as_py(), piece["b"][-1].as_py())
                        say(f"    item {i}: first key {first} last key {last}")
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
