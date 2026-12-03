"""End-to-end evaluation of the writable SpiralDB database, as switched on by ITL-1844.

One job holding every table kind (a cached source: ``sdb_v2``; a function pod: ``pdb_v2``
and ``rdb_v1``; a logged operator node: ``odb_v3``; a side-effect sink: ``tdb_v2``) is run
through each scenario on Delta and on a writable SpiralDB database, and every stored table is compared
value for value, apart from the columns a run fills with its own time or a random id.

Scenarios: a first run (sync), a second run with one more input row, a REPLAY run of the
operator, an async run (``run_async``) and a node run on fresh job names, a separate
result database on the same dataset, a saved job loaded with the database and read back, a
load-only run, and a second writer refused while a lease is held.

    uv run python docs/dev/scripts/itl_1844_database_evaluation.py fake
    uv run python docs/dev/scripts/itl_1844_database_evaluation.py live \\
        --project <test project> --dataset <test dataset>

``live`` needs a sign-in spiral-sdk finds (the ``SPIRAL_*`` environment variables) and
writes into the given dataset only: database tables of job names starting with
``itl1844_eval_<UTC stamp>``, and one lease table per run. spiral-sdk cannot drop a keyed
table, so they stay; the report lists every one. Prints a JSON report.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
import tempfile
import time
import warnings
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO))

from orcapod import PipelineJob, function_pod  # noqa: E402
from orcapod.core.operators import SelectDataColumns  # noqa: E402
from orcapod.core.sources.cached_source import CachedSource  # noqa: E402
from orcapod.databases import (  # noqa: E402
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    SpiralDBKeyedConnector,
    spiraldb_lease,  # noqa: E402
)
from orcapod.databases.spiraldb_keyed.connector import _open_keyed_table  # noqa: E402
from orcapod.databases.spiraldb_keyed.identity import spiral_table_name  # noqa: E402
from orcapod.databases.spiraldb_keyed.write_scope import take_lease  # noqa: E402
from orcapod.databases.store_table_names import spiral_lease_table_name  # noqa: E402
from orcapod.side_effects import SideEffectPod, sink_pod  # noqa: E402
from orcapod.sources import ArrowTableSource  # noqa: E402
from orcapod.types import CacheMode  # noqa: E402

VOLATILE = {
    "__data_id",
    "__pipeline_record_id",
    "__pipeline_run_id",
    "__pod_ts",
    "__recorded_at",
    "_source_total",
    "_source_ratio",
    "executed_at",
    "pipeline_run_id",
}
# The job names are ``itl1844_eval_<stamp>_<suffix>``.
JOB_SUFFIXES = ("sync", "run_async", "node_run", "results", "refused")
CALLS: list[tuple[int, int]] = []
SENT: list[int] = []


@function_pod(output_keys=("total", "ratio"))
def combine(x: int, y: int) -> tuple[int, float]:
    """The function pod (counted)."""
    CALLS.append((x, y))
    return x + y, x / y


def deliver(total: int, ratio: float, ctx: Any) -> None:
    """The side effect: records each delivered total."""
    SENT.append(total)


def rows(n: int) -> pa.Table:
    """``n`` input rows: two tags, two data columns."""
    schema = pa.schema(
        [
            pa.field("unit", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    return pa.Table.from_pylist(
        [
            {"unit": f"u{i % 3}", "trial": i // 3, "x": i + 1, "y": 2 * i + 5}
            for i in range(n)
        ],
        schema=schema,
    )


def trials(name: str, database: Any, *, n: int) -> CachedSource:
    """The job's input: ``n`` rows, cached in ``database`` (slot ``trials``)."""
    return CachedSource(
        ArrowTableSource(
            rows(n),
            tag_columns=["unit", "trial"],
            tag_only_columns=True,
            source_id="trials",
            record_id_columns=["unit", "trial"],
        ),
        cache_database=database.at(name, "cache"),
    )


def build(
    name: str,
    database: Any,
    *,
    n: int,
    result_database: Any = None,
    cache_mode: CacheMode = CacheMode.LOG,
) -> PipelineJob:
    """The evaluated job: every table kind."""
    job = PipelineJob(name=name, database=database, result_database=result_database)
    with job:
        out = combine.pod(trials(name, database, n=n), label="combine")
        SelectDataColumns(["total", "ratio"])(out, label="select")
        sink = sink_pod(deliver)
        assert isinstance(sink, SideEffectPod)
        sink.process(out, label="sink")
    job.nodes["select"].attach_databases(
        pipeline_database=database.at(name), cache_mode=cache_mode
    )
    return job


def comparable(table: pa.Table) -> tuple[dict[str, str], list[tuple[Any, ...]]]:
    """The Arrow type of every kept column, and the rows as native values in no row
    order (sorted by their repr, so values of differing types still sort); the
    volatile columns are left out."""
    kept = [c for c in sorted(table.column_names) if c not in VOLATILE]
    types = {c: str(table.schema.field(c).type) for c in kept}
    values = sorted(
        (tuple(r[c] for c in kept) for r in table.select(kept).to_pylist()), key=repr
    )
    return types, values


def same_table(a: pa.Table | None, b: pa.Table | None) -> bool:
    """Both present, with the same column names, kept column types and rows."""
    return (
        a is not None
        and b is not None
        and a.schema.names == b.schema.names
        and comparable(a) == comparable(b)
    )


def compare(spiral_db: Any, delta: Any, prefix: tuple[str, ...]) -> dict[str, Any]:
    """Every table under ``prefix``: the same paths and rows on both."""
    return compare_paths(
        spiral_db, [(p, delta, p) for p in delta.list_table_paths(prefix)], prefix
    )


def compare_paths(
    spiral_db: Any,
    expected: list[tuple[tuple[str, ...], Any, tuple[str, ...]]],
    prefix: tuple[str, ...],
) -> dict[str, Any]:
    """The database's tables under ``prefix`` against ``expected``: each database table path with
    the database and path it must equal there."""
    paths = sorted(spiral_db.list_table_paths(prefix))
    report: dict[str, Any] = {
        "same_paths": paths == sorted(p for p, _, _ in expected),
        "tables": {},
    }
    for path, database, other in sorted(expected, key=lambda e: e[0]):
        a = spiral_db.get_all_records(path) if path in paths else None
        same = same_table(a, database.get_all_records(other))
        report["tables"]["/".join(path)] = {
            "layout": path[-1],
            "rows": None if a is None else a.num_rows,
            "same_as_delta": same,
        }
    report["ok"] = report["same_paths"] and all(
        t["same_as_delta"] for t in report["tables"].values()
    )
    return report


def timed(report: dict[str, Any], label: str, run: Any) -> Any:
    start = time.perf_counter()
    result = run()
    report.setdefault("seconds", {})[label] = round(time.perf_counter() - start, 3)
    return result


def evaluate(
    project: str, dataset: str, stamp: str, work: Path, report: dict[str, Any]
) -> None:
    """Run every scenario, filling ``report`` as each one ends."""

    def spiral_db() -> ConnectorArrowDatabase:
        return ConnectorArrowDatabase(
            SpiralDBKeyedConnector(project, dataset, writable=True)
        )

    delta = DeltaTableDatabase(work / "delta")
    s = report["scenarios"]

    # 1. first run, sync.
    name = f"itl1844_eval_{stamp}_sync"
    on_spiral = spiral_db()
    CALLS.clear()
    _ = timed(report, "first run (spiral)", lambda: build(name, on_spiral, n=6).run())
    spiral_calls = len(CALLS)
    _ = build(name, delta, n=6).run()
    s["first run"] = {
        **compare(on_spiral, delta, (name,)),
        "calls_on_spiral": spiral_calls,
    }

    # 2. one more input row: only it is computed and delivered.
    CALLS.clear()
    SENT.clear()
    _ = timed(report, "new row (spiral)", lambda: build(name, spiral_db(), n=7).run())
    spiral_calls, spiral_sent = len(CALLS), len(SENT)
    _ = build(name, delta, n=7).run()
    s["new row"] = {
        **compare(spiral_db(), delta, (name,)),
        "calls_on_spiral": spiral_calls,
        "delivered_on_spiral": spiral_sent,
    }

    # 3. REPLAY of the operator cache.
    replayed = []
    for database in (spiral_db(), delta):
        job = build(name, database, n=7, cache_mode=CacheMode.REPLAY)
        _ = job.run()
        replayed.append(comparable(job.nodes["select"].as_table()))
    # The incremental run stored seven rows: an empty replay on both is no success.
    s["replay"] = {
        "ok": replayed[0] == replayed[1] and len(replayed[0][1]) == 7,
        "rows": len(replayed[0][1]),
    }

    # 4. run_async and 5. node runs, on fresh names.
    for label, run in (
        ("run_async", lambda job: asyncio.run(job.run_async())),
        ("node run", lambda job: [job.nodes[k].run() for k in ("select", "sink")]),
    ):
        fresh = f"itl1844_eval_{stamp}_{label.replace(' ', '_')}"
        _ = timed(
            report, f"{label} (spiral)", lambda: run(build(fresh, spiral_db(), n=6))
        )
        _ = run(build(fresh, delta, n=6))
        s[label] = compare(spiral_db(), delta, (fresh,))

    # 6. a separate result database on the same dataset (one lease).
    fresh = f"itl1844_eval_{stamp}_results"
    results_delta = DeltaTableDatabase(work / "delta_results")
    _ = build(
        fresh, spiral_db(), n=6, result_database=spiral_db().at(fresh, "results")
    ).run()
    _ = build(fresh, delta, n=6, result_database=results_delta).run()
    s["separate results"] = compare_paths(
        spiral_db(), separate_results_expected(fresh, delta, results_delta), (fresh,)
    )

    # 7. save, load with the database, read back, load-only run.
    saved = work / "job.json"
    build(name, spiral_db(), n=7).save(saved)
    loaded = PipelineJob.load(saved, database=spiral_db())
    read = {
        k: loaded.nodes[k].as_source().as_table().num_rows
        for k in ("combine", "select")
    }
    # The cached source is not rebuilt on load: bind its slot, so the load-only run
    # loads the whole branch.
    loaded.bind(sources={"trials": trials(name, spiral_db(), n=7)})
    _ = loaded.run(load_only=True)
    s["save and load"] = save_and_load_outcome(
        '"writable": true' in saved.read_text(),
        read,
        loaded.nodes["select"].as_table().num_rows,
    )

    # 8. a second writer is refused while another holds the lease.
    _, release = take_lease(
        SpiralDBKeyedConnector(project, dataset, writable=True),
        "evaluation: another writer",
    )
    fresh = f"itl1844_eval_{stamp}_refused"
    try:
        build(fresh, spiral_db(), n=6).run()
        refused = False
    except spiraldb_lease.LeaseBusyError:
        refused = True
    finally:
        release()
    s["second writer"] = {
        "refused": refused,
        "nothing_written": spiral_db().list_table_paths((fresh,)) == [],
    }

    report["ok"] = succeeded(s)


def separate_results_expected(
    name: str, delta: Any, results_delta: Any
) -> list[tuple[tuple[str, ...], Any, tuple[str, ...]]]:
    """Where each database table of the separate-results job must equal a Delta table:
    a result table (under ``<name>/results``) the same path in ``results_delta``, any
    other the same path in ``delta``."""
    return [(p, delta, p) for p in delta.list_table_paths((name,))] + [
        ((name, "results", *p), results_delta, p)
        for p in results_delta.list_table_paths()
    ]


def save_and_load_outcome(
    flag_saved: bool, rows_read: dict[str, int], load_only_rows: int
) -> dict[str, Any]:
    """The "save and load" scenario's record: ok only when both the stored rows read
    back and the load-only run's rows are the seven expected.

    Args:
        flag_saved: Whether the saved job file holds the database flag.
        rows_read: Rows read back from each node's stored results, by node.
        load_only_rows: Rows of the load-only run's last node.
    """
    return {
        "writable_flag_saved": flag_saved,
        "rows_read": rows_read,
        "load_only_rows": load_only_rows,
        "ok": rows_read == {"combine": 7, "select": 7} and load_only_rows == 7,
    }


def succeeded(scenarios: dict[str, Any]) -> bool:
    """Every scenario as expected: tables as on Delta and the recorded outcomes.

    The first run computes all six rows; the new row is the only one computed and
    delivered; the database flag is saved; the load-only run loads seven rows; a refused
    writer wrote nothing.
    """
    first, new = scenarios.get("first run", {}), scenarios.get("new row", {})
    saved, second = (
        scenarios.get("save and load", {}),
        scenarios.get("second writer", {}),
    )
    return (
        all(v.get("ok", True) for v in scenarios.values())
        and first.get("calls_on_spiral") == 6
        and new.get("calls_on_spiral") == 1
        and new.get("delivered_on_spiral") == 1
        and saved.get("writable_flag_saved") is True
        and saved.get("load_only_rows") == 7
        and second.get("refused") is True
        and second.get("nothing_written") is True
    )


def database_tables(project: str, dataset: str, stamp: str) -> list[dict[str, str]]:
    """Every database table of this evaluation's jobs, by name and layout.

    Listed under each job name only: a listing of the whole dataset is refused when the
    dataset holds a table of another table format under a database table name.
    """
    spiral_db = ConnectorArrowDatabase(
        SpiralDBKeyedConnector(project, dataset, writable=True)
    )
    every = sorted(
        path
        for job_name in sorted({f"itl1844_eval_{stamp}_{x}" for x in JOB_SUFFIXES})
        for path in spiral_db.list_table_paths((job_name,))
    )
    return [
        {"name": spiral_table_name(p), "layout": p[-1], "path": "/".join(p)}
        for p in every
    ]


def lease_tables(project: str, dataset: str) -> list[dict[str, str]]:
    """The dataset's lease generation tables (contiguous from 1), by name and id."""
    connector = SpiralDBKeyedConnector(project, dataset)
    client = connector._client  # pyright: ignore[reportPrivateUsage]  # a listing for the report
    found: list[dict[str, str]] = []
    generation = 1
    while True:
        name = spiral_lease_table_name(generation)
        table = _open_keyed_table(client, project, dataset, name)
        if table is None:
            return found
        found.append({"name": name, "id": str(table.resource_id)})
        generation += 1


def inventory(
    report: dict[str, Any], label: str, listing: Callable[[], list[dict[str, str]]]
) -> list[dict[str, str]] | None:
    """``listing()``, or ``None`` with its error recorded under ``inventory_errors``
    (the evaluation's own error, if any, stays in ``error``)."""
    try:
        return listing()
    except Exception as exc:  # best-effort: the report is printed whatever fails here
        report.setdefault("inventory_errors", {})[label] = (
            f"{type(exc).__name__}: {exc}"
        )
        return None


@contextlib.contextmanager
def fake_service(work: Path) -> Iterator[None]:
    from tests.test_databases import fake_spiral_sdk as fake

    with fake.install(work / "fake"):
        yield


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("mode", choices=["fake", "live"])
    parser.add_argument("--project", default="p")
    parser.add_argument("--dataset", default="d")
    args = parser.parse_args()
    warnings.filterwarnings("ignore")  # the report is the output
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        work = Path(tmp)
        if args.mode == "fake":
            stack.enter_context(fake_service(work))
        report: dict[str, Any] = {"stamp": stamp, "scenarios": {}, "ok": False}
        print(f"stamp {stamp}", file=sys.stderr)
        before = inventory(
            report,
            "lease tables before",
            lambda: lease_tables(args.project, args.dataset),
        )
        try:
            evaluate(args.project, args.dataset, stamp, work, report)
        except Exception as exc:  # reported with every table made so far
            report["error"] = f"{type(exc).__name__}: {exc}"
            report["ok"] = False
        # Every table this run made, also after a failed scenario; an inventory that
        # fails (the service still down) is reported apart and never hides the report.
        report["database_tables"] = inventory(
            report,
            "database tables",
            lambda: database_tables(args.project, args.dataset, stamp),
        )
        after = inventory(
            report,
            "lease tables after",
            lambda: lease_tables(args.project, args.dataset),
        )
        if before is not None and after is not None:
            known = {t["name"] for t in before}
            report["lease_tables_created"] = [
                t for t in after if t["name"] not in known
            ]
    if "inventory_errors" in report:  # the tables made are not all known
        report["ok"] = False
    report["mode"] = args.mode
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
