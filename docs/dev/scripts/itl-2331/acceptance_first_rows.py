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
   the rows of step 3.

Every line printed passes through ``redact`` (no project, dataset, table name or id).
The table is dropped at the end, also after a failure, and the drop is checked.
Standard error names the table each run creates and drops, for a manual drop after a
crash; the committed output is standard output only.

Usage (from the repository root, with a workload sign-in in the environment and the
test project's id in ``PROBE_PROJECT``)::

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
        self.first_rows: list[int] = []
        self.key_scans = 0
        table_class: Any = connector_module.SpiralDBTable
        self._first = table_class._first_rows_batches
        self._key_scan = table_class._key_scan
        requests = self

        def first_rows_batches(
            handle: Any, table: Any, plan: Any, after: Any, limit: int
        ) -> Any:
            requests.first_rows.append(limit)
            return requests._first(handle, table, plan, after, limit)

        def key_scan(table: Any, *args: Any, **kwargs: Any) -> Any:
            requests.key_scans += 1
            return requests._key_scan(table, *args, **kwargs)

        table_class._first_rows_batches = first_rows_batches
        table_class._key_scan = key_scan

    def reset(self) -> None:
        self.first_rows = []
        self.key_scans = 0


def timed(
    label: str,
    run: Callable[[], Any],
    requests: _Requests,
    *,
    expect_error: bool = False,
) -> Any:
    """Run one read, timing it, and print one line about it; a failure that is not
    expected is recorded in ``_FAILURES``."""
    requests.reset()
    start = time.perf_counter()
    error = None
    result = None
    try:
        result = run()
    except Exception as exc:  # noqa: BLE001 - acceptance reports every failure
        error = f"{type(exc).__name__}: {exc}"
    seconds = time.perf_counter() - start
    rows = result.num_rows if isinstance(result, pa.Table) else "-"
    say(
        f"[{label}] rows={rows} seconds={seconds:.2f} "
        f"first_rows_requests={requests.first_rows} key_scans={requests.key_scans}"
        + (f" ERROR={error}" if error else "")
    )
    if error is not None and not expect_error:
        _FAILURES.append(f"{label}: {error}")
    return result


def first_keys(n: int) -> list[tuple[str, int, int]]:
    """Return the first ``n`` keys of the table, in key order."""
    return sorted(
        (hash_of(h), h * PROBES_PER_HASH + p, unit)
        for h in range(HASHES)
        for p in range(PROBES_PER_HASH)
        for unit in range(UNITS)
    )[:n]


def check_rows(label: str, table: pa.Table | None) -> None:
    """Check the rows of a read: the first ``LIMIT`` keys, in key order, once each,
    with the value of the write that holds each key."""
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
    _SECRETS.append(table_id)
    sys.stderr.write(f"CREATED {project_id}.{dataset}.{name} id={table_id}\n")
    requests = _Requests()
    total = HASHES * PROBES_PER_HASH * UNITS
    try:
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

        timed(
            f"1. SDK: one scan of every column, limit={LIMIT}, batch_rows=8192",
            lambda: sdk_read(table, None, LIMIT),
            requests,
            expect_error=True,
        )
        timed(
            "2. SDK: one scan of the key columns, every row",
            lambda: sdk_read(table, ["version", "probe", "unit"], None),
            requests,
            expect_error=True,
        )

        def source(**kwargs: Any) -> SpiralDBTableSource:
            kwargs.setdefault("max_rows", None)
            return SpiralDBTableSource(
                project_id, name, dataset=dataset, tag_only_columns=True, **kwargs
            )

        forget_key_planned_tables()
        first = timed(
            f"3. Orcapod limit={LIMIT} as_table()",
            lambda: source(limit=LIMIT).as_table(),
            requests,
        )
        check_rows("3", first)
        marked = key_planned_piece_rows(table_id) is not None
        say(f"  table marked as key planned after 3: {marked}")
        if marked:
            _FAILURES.append("3: a read of the first rows marked the table")

        mark_key_planned(table_id)
        again = timed(
            f"4. Orcapod limit={LIMIT} as_table(), table marked",
            lambda: source(limit=LIMIT).as_table(),
            requests,
        )
        check_rows("4", again)
        if requests.key_scans:
            _FAILURES.append("4: a read of the first rows scanned the key columns")
        forget_key_planned_tables()

        holder: dict[str, Any] = {}

        def head() -> pa.Table:
            view = source().head(LIMIT)
            holder["note"] = view.description
            return view.as_table()

        shown = timed(f"5. Orcapod head({LIMIT})", head, requests)
        check_rows("5", shown)
        say(f"  head note: {holder.get('note')!r}")

        tool = migration_tool()

        def digest() -> Any:
            with SpiralDBKeyedConnector(project_id, dataset) as connector:
                return tool.first_rows_digest(connector, name)

        found = timed("6. migration script first_rows_digest", digest, requests)
        if first is not None and tool.FIRST_ROWS == LIMIT:
            with SpiralDBKeyedConnector(project_id, dataset) as connector:
                schema = connector.lookup_table(name).arrow_schema()
            rows = first.select(schema.names).cast(schema)
            expected = get_default_context().arrow_hasher.hash_table(rows).to_string()
            say(f"  digest equals the hash of the rows of 3: {found == expected}")
            if found != expected:
                _FAILURES.append("6: the digest differs from the rows of 3")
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
