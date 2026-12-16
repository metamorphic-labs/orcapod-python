"""Live acceptance of the read of a keyed table's first rows (ITL-2331).

Builds one throwaway keyed table in a test project, shaped like the tables whose
limited reads SpiralDB refused: a key ``(version string, probe int64, unit int64)``
and one wide binary column of incompressible bytes, written in overlapping writes
where every few consecutive keys lie in different writes (write ``w`` holds the units
equal to ``w`` modulo ``WRITES``: the worst case of ITL-2026's run 4). Then, all at
the table's latest version:

1. the SDK directly: one scan of ``LIMIT`` rows of every column, with the 8,192-row
   batches Orcapod asked for before ITL-2331;
2. the SDK directly: one scan of the key columns alone, every row;
3. ``SpiralDBTableSource(limit=LIMIT, max_rows=None).as_table()``: the first rows, by
   direct requests (the requests and their limits are printed);
4. the same with the table marked as key planned: still no key scan;
5. ``head(LIMIT)`` of an unrestricted source, and its note;
6. the migration script's first-rows read (``first_rows_digest``), against the hash of
   the table's first ``FIRST_ROWS`` rows read in one request without a limit's
   halving.

Steps 3 to 6 each must make at least one direct request and no key scan. The run
shows a budget retry only when step 1 is refused for the budget and step 3 made more
than one request; otherwise it says the retry was not shown (the run still checks
the rows). Every line printed passes through ``redact`` (no project, dataset, table
name or id). The table is dropped at the end, also after a failure, and the drop is
checked: only SpiralDB's "resource not found" counts as gone. A failed drop or an
inconclusive check fails the run. Standard error names the table each run creates and
drops, for a manual drop after a crash; the committed output is standard output only.

Usage, from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``:

    uv run --extra spiraldb python docs/dev/scripts/itl-2331/acceptance_first_rows.py
"""

from __future__ import annotations

import importlib.util
import logging
import os
import sys
import time
import traceback
import urllib.parse
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import spiral as sp  # pyright: ignore[reportMissingImports]  # the spiraldb extra, which the lint job does not install

from orcapod.contexts import get_default_context
from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]
    _service_address,  # pyright: ignore[reportPrivateUsage]
    is_request_budget_refusal,
)
from orcapod.databases.spiraldb_keyed.key_planned import (
    forget_key_planned_tables,
    key_planned_piece_rows,
    mark_key_planned,
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in
from orcapod.sources import SpiralDBTableSource

HASHES = int(os.environ.get("PROBE_HASHES", "2"))
PROBES_PER_HASH = int(os.environ.get("PROBE_PROBES", "10"))
UNITS = int(os.environ.get("PROBE_UNITS", "60"))
VALUE_BYTES = int(os.environ.get("PROBE_VALUE_BYTES", str(1024 * 1024)))
WRITES = int(os.environ.get("PROBE_WRITES", "12"))
LIMIT = int(os.environ.get("PROBE_LIMIT", "20"))
_SCRIPT = Path(__file__).parents[4] / "scripts" / "migrate_spiral_schemas.py"
_NOT_FOUND = "resource not found"
"""What spiral-sdk 0.16.80 says, in a ``SpiralError``, for a table id that is gone."""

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
        """Print one record."""
        say(f"  log {record.levelname}: {record.getMessage()}")


def hash_of(index: int) -> str:
    """Return the hash-like ``version`` value number ``index``."""
    return f"{index:02d}" + "ab" * 15


def rows_for(write: int) -> pa.Table:
    """Return the rows the write ``write`` holds: the units equal to it mod ``WRITES``."""
    versions, probes, units = [], [], []
    for h in range(HASHES):
        for p in range(PROBES_PER_HASH):
            for unit in range(UNITS):
                if unit % WRITES == write:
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


class _Requests:
    """Records each request of a first-rows read (its limit) and each key scan."""

    def __init__(self) -> None:
        """Wrap the connector's request and key-scan methods to record their calls."""
        self.first_rows: list[int] = []
        self.key_scans = 0
        table_class: Any = connector_module.SpiralDBTable
        self._first = table_class._first_rows_batches
        self._key_scan = table_class._key_scan
        requests = self

        def first_rows_batches(
            handle: Any, table: Any, plan: Any, after: Any, limit: int
        ) -> Any:
            """Record one request of a first-rows read, then make it."""
            requests.first_rows.append(limit)
            return requests._first(handle, table, plan, after, limit)

        def key_scan(handle: Any, *args: Any, **kwargs: Any) -> Any:
            """Record one key scan, then make it."""
            requests.key_scans += 1
            return requests._key_scan(handle, *args, **kwargs)

        table_class._first_rows_batches = first_rows_batches
        table_class._key_scan = key_scan

    def reset(self) -> None:
        """Forget the calls recorded."""
        self.first_rows = []
        self.key_scans = 0


def timed(
    label: str,
    run: Callable[[], Any],
    requests: _Requests,
    *,
    expect_error: bool = False,
    direct: bool = False,
) -> tuple[Any, BaseException | None]:
    """Run one read, timing it, and print one line about it.

    Args:
        label: What the read is, for the line printed.
        run: The read.
        requests: The recorder of requests and key scans, reset first.
        expect_error: Whether the read may fail; any other failure is recorded in
            ``_FAILURES``.
        direct: Whether the read must make at least one direct request of the first
            rows and no key scan; a read that does not is recorded in ``_FAILURES``.

    Returns:
        The read's result (``None`` when it failed) and its error, if any.
    """
    requests.reset()
    start = time.perf_counter()
    error: BaseException | None = None
    result = None
    try:
        result = run()
    except Exception as exc:  # noqa: BLE001 - acceptance reports every failure
        error = exc
    seconds = time.perf_counter() - start
    rows = result.num_rows if isinstance(result, pa.Table) else "-"
    say(
        f"[{label}] rows={rows} seconds={seconds:.2f} "
        f"first_rows_requests={requests.first_rows} key_scans={requests.key_scans}"
        + (f" ERROR={type(error).__name__}: {error}" if error is not None else "")
    )
    if error is not None and not expect_error:
        _FAILURES.append(f"{label}: {type(error).__name__}: {error}")
    if direct and (not requests.first_rows or requests.key_scans):
        _FAILURES.append(f"{label}: not read by direct requests alone")
    return result, error


def first_keys(n: int) -> list[tuple[str, int, int]]:
    """Return the first ``n`` keys of the table, in key order."""
    return sorted(
        (hash_of(h), h * PROBES_PER_HASH + p, unit)
        for h in range(HASHES)
        for p in range(PROBES_PER_HASH)
        for unit in range(UNITS)
    )[:n]


def check_rows(label: str, table: pa.Table | None) -> None:
    """Check the rows of a read.

    They must be the first ``LIMIT`` keys, in key order, once each, with the value of
    the write that holds each key; a failed check is recorded in ``_FAILURES``.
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
    gens_match = all(g == u % WRITES for g, u in zip(gens, units, strict=True))
    expected = first_keys(LIMIT)
    say(
        f"  rows={len(keys)} expected={len(expected)} distinct_keys={len(set(keys))} "
        f"key_order={keys == sorted(keys)} keys_match={keys == expected} "
        f"gen_matches_write={gens_match}"
    )
    if not (keys == expected and gens_match):
        _FAILURES.append(f"{label}: rows are not the first {LIMIT} keys")


def sdk_read(table: Any, columns: list[str] | None, limit: int | None) -> pa.Table:
    """Read with one SDK scan, with the 8,192-row batches Orcapod asked for before."""
    batches = list(table.scan(columns, limit=limit, batch_rows=8_192).to_reader())
    return pa.Table.from_batches(batches)


def migration_tool() -> Any:
    """Return the migration script as a module."""
    spec = importlib.util.spec_from_file_location("migrate_spiral_schemas", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def measure(project_id: str, dataset: str, name: str, table: Any) -> None:
    """Write the table, then take the measurements (steps 1 to 6)."""
    table_id = str(table.resource_id)
    requests = _Requests()
    total = HASHES * PROBES_PER_HASH * UNITS
    say(
        f"table: key (version string, probe int64, unit int64), {total} rows, v = "
        f"{VALUE_BYTES:,} random bytes, about {total * VALUE_BYTES / 2**20:.0f} MiB "
        f"of values, written in {WRITES} overlapping writes (write w holds the "
        f"units equal to w mod {WRITES}); limit {LIMIT}"
    )
    for write in range(WRITES):
        start = time.perf_counter()
        table = table.append(rows_for(write))
        say(f"write {write + 1}: {time.perf_counter() - start:.1f} s")

    _, legacy_error = timed(
        f"1. SDK: one scan of every column, limit={LIMIT}, batch_rows=8192",
        lambda: sdk_read(table, None, LIMIT),
        requests,
        expect_error=True,
    )
    legacy_refused = legacy_error is not None and is_request_budget_refusal(
        legacy_error
    )
    if legacy_error is not None and not legacy_refused:
        _FAILURES.append("1: refused for another reason than the budget")
    timed(
        "2. SDK: one scan of the key columns, every row",
        lambda: sdk_read(table, ["version", "probe", "unit"], None),
        requests,
        expect_error=True,
    )

    def source(**kwargs: Any) -> SpiralDBTableSource:
        """A source over the table, with no ``max_rows``."""
        kwargs.setdefault("max_rows", None)
        return SpiralDBTableSource(
            project_id, name, dataset=dataset, tag_only_columns=True, **kwargs
        )

    forget_key_planned_tables()
    first, first_error = timed(
        f"3. Orcapod limit={LIMIT} as_table()",
        lambda: source(limit=LIMIT).as_table(),
        requests,
        direct=True,
    )
    retried = len(requests.first_rows) > 1
    failures_before = len(_FAILURES)
    check_rows("3", first)
    rows_right = len(_FAILURES) == failures_before
    marked = key_planned_piece_rows(table_id) is not None
    say(f"  table marked as key planned after 3: {marked}")
    if marked:
        _FAILURES.append("3: a read of the first rows marked the table")
    if legacy_refused and retried and first_error is None and rows_right:
        say("  budget retry shown: the scan of 1 was refused, and 3 read on retrying")
    else:
        say(
            "  budget retry NOT shown: the scan of 1 was not refused for the budget, "
            "3 failed or read wrong rows, or 3 read in one request (a larger PROBE_VALUE_BYTES shows it)"
        )

    mark_key_planned(table_id)
    again, _ = timed(
        f"4. Orcapod limit={LIMIT} as_table(), table marked",
        lambda: source(limit=LIMIT).as_table(),
        requests,
        direct=True,
    )
    check_rows("4", again)
    forget_key_planned_tables()

    holder: dict[str, Any] = {}

    def head() -> pa.Table:
        """Read ``head(LIMIT)`` and keep its note."""
        view = source().head(LIMIT)
        holder["note"] = view.description
        return view.as_table()

    shown, _ = timed(f"5. Orcapod head({LIMIT})", head, requests, direct=True)
    check_rows("5", shown)
    say(f"  head note: {holder.get('note')!r}")

    tool = migration_tool()

    def digest() -> Any:
        """Return the migration script's digest of the table's first rows."""
        with SpiralDBKeyedConnector(project_id, dataset) as connector:
            return tool.first_rows_digest(connector, name)

    found, _ = timed(
        "6. migration script first_rows_digest", digest, requests, direct=True
    )
    # The reference: the first FIRST_ROWS rows of the key-only order, read by one
    # SDK request per key (a request of one row, which the budget admits).
    reference_keys = first_keys(tool.FIRST_ROWS)
    batches = [
        batch
        for key in reference_keys
        for batch in table.scan(
            None,
            limit=1,
            batch_rows=1,
            key_ranges=[
                sp.KeyRange(
                    sp.KeyBound(
                        (
                            sp.literal(key[0], pa.string()),
                            sp.literal(key[1], pa.int64()),
                            sp.literal(key[2], pa.int64()),
                        ),
                        True,
                    ),
                    sp.KeyBound(
                        (
                            sp.literal(key[0], pa.string()),
                            sp.literal(key[1], pa.int64()),
                            sp.literal(key[2], pa.int64()),
                        ),
                        True,
                    ),
                )
            ],
        ).to_reader()
    ]
    with SpiralDBKeyedConnector(project_id, dataset) as connector:
        schema = connector.lookup_table(name).arrow_schema()
    reference_rows = pa.Table.from_batches(batches)
    read_keys = list(
        zip(
            reference_rows["version"].to_pylist(),
            reference_rows["probe"].to_pylist(),
            reference_rows["unit"].to_pylist(),
            strict=True,
        )
    )
    if read_keys != reference_keys:
        _FAILURES.append("6: the key-by-key reference does not hold the expected keys")
    rows = reference_rows.select(schema.names).cast(schema)
    expected = get_default_context().arrow_hasher.hash_table(rows).to_string()
    say(
        f"  digest equals the hash of the first {tool.FIRST_ROWS} rows read key by "
        f"key: {found == expected}"
    )
    if found != expected:
        _FAILURES.append("6: the digest differs from the rows read key by key")


def drop(client: Any, table_id: str) -> None:
    """Drop the table and check it is gone; a failure is recorded in ``_FAILURES``."""
    url = (
        f"{_service_address(client)}/v1/tables/{urllib.parse.quote(table_id, safe='')}"
    )
    if not url.startswith("https://"):
        sys.stderr.write(f"NOT DROPPED (not https) id={table_id}\n")
        _FAILURES.append("cleanup: the service address is not https; drop by hand")
        return
    try:
        _http_drop_keyed_table(url, client._native.access_token())  # pyright: ignore[reportPrivateUsage]
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write(f"DROP FAILED id={table_id}: {exc}\n")
        say(f"DROP FAILED: {type(exc).__name__}")
        _FAILURES.append("cleanup: the drop failed; drop by hand")
        return
    try:
        client.keyed_table_by_id(table_id)
    except sp.SpiralError as exc:
        gone = _NOT_FOUND in str(exc)
        verdict = "gone" if gone else f"inconclusive ({type(exc).__name__})"
    except Exception as exc:  # noqa: BLE001 - anything else proves nothing
        gone = False
        verdict = f"inconclusive ({type(exc).__name__})"
    else:
        gone = False
        verdict = "still opens"
    sys.stderr.write(f"DROPPED id={table_id} check={verdict}\n")
    say(f"table dropped, open by id: {verdict}")
    if not gone:
        _FAILURES.append(f"cleanup: after the drop the table {verdict}; check by hand")


def main() -> None:
    """Build the table, take the measurements and drop the table."""
    project_id = os.environ.get("PROBE_PROJECT", "")
    if not project_id:
        raise SystemExit(
            "set PROBE_PROJECT to a test project that may hold throwaway tables"
        )
    dataset = "itl2331_probe"
    name = f"firstrows_{uuid.uuid4().hex[:8]}"
    _SECRETS.extend([project_id, dataset, name])
    orcapod_log = logging.getLogger("orcapod.databases.spiraldb_keyed.connector")
    orcapod_log.addHandler(_Say())
    orcapod_log.setLevel(logging.INFO)
    require_sign_in()
    client = sp.Client()
    key_schema = pa.schema(
        [("version", pa.string()), ("probe", pa.int64()), ("unit", pa.int64())]
    )
    table = client.project(project_id).create_keyed_table(dataset, name, key_schema)
    table_id = str(table.resource_id)
    try:
        _SECRETS.append(table_id)
        sys.stderr.write(f"CREATED {project_id}.{dataset}.{name} id={table_id}\n")
        measure(project_id, dataset, name, table)
    except Exception:
        say(traceback.format_exc())
        raise
    finally:
        drop(client, table_id)


if __name__ == "__main__":
    main()
    if _FAILURES:
        say("FAILED CHECKS: " + "; ".join(_FAILURES))
        sys.exit(1)
