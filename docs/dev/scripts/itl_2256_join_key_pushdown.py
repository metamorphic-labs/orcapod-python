"""Measure the join key pushdown (ITL-2256) on a large synthetic keyed table.

A job joins a small input of ``(group, unit)`` pairs with a keyed table of
``groups x units x times`` rows, once with the pushdown on and once off, for several
numbers of pairs. It prints, per run, the wall time of ``job.run()`` in seconds and the
rows the scan handed over (``rows_read``) and the rows its key ranges selected before
the scan's filter (``range_rows``).

Runs against the disk-backed pyspiral fake of the test suite (no SpiralDB service): the
fake reads the stored snapshot and applies the key ranges and the filter itself, so the
times measure Orcapod's side of a read (planning the ranges, building the rows, the
exact match after the read) and the fake's own scan, never the service's pruning.

Usage (from the repository root):

    uv run python docs/dev/scripts/itl_2256_join_key_pushdown.py [--route sync]
    uv run python docs/dev/scripts/itl_2256_join_key_pushdown.py --respect-thresholds --pairs 256 1024
"""

from __future__ import annotations

import argparse
import random
import sys
import tempfile
import time
import warnings
from typing import Any
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from orcapod import PipelineJob, function_pod  # noqa: E402
from orcapod.databases import InMemoryArrowDatabase  # noqa: E402
from orcapod.pipeline import SyncPipelineOrchestrator  # noqa: E402
from orcapod.pipeline import AsyncPipelineOrchestrator  # noqa: E402
from orcapod.pipeline import key_demand  # noqa: E402
from orcapod.sources import DictSource, SpiralDBTableSource  # noqa: E402
from tests.test_databases import fake_spiral_sdk as fake  # noqa: E402

GROUPS = 40
UNITS = 250


def _table(times: int) -> pa.Table:
    groups, units, ts = [], [], []
    for g in range(GROUPS):
        for u in range(UNITS):
            for t in range(times):
                groups.append(f"g{g:03d}")
                units.append(u)
                ts.append(t)
    n = len(groups)
    return pa.table(
        {
            "group": pa.array(groups, pa.large_string()),
            "unit": pa.array(units, pa.int64()),
            "t": pa.array(ts, pa.int64()),
            "value": pa.array(range(n), pa.int64()),
            "weight": pa.array([i * 0.5 for i in range(n)], pa.float64()),
        }
    )


@function_pod(output_keys="score")
def score(rate: float) -> float:
    return rate * 2


def _run(
    pairs: list[tuple[str, int]], pushdown: bool, route: str, times: int
) -> tuple[float, int, int]:
    small = DictSource(
        [{"group": g, "unit": u, "rate": float(u)} for g, u in pairs],
        tag_columns=["group", "unit"],
        source_id="small",
        tag_only_columns=True,
    )
    job = PipelineJob(name="m", database=InMemoryArrowDatabase())
    with job:
        results: Any = score.pod(small, label="results")
        big = SpiralDBTableSource("p", "big", tag_only_columns=True, max_rows=None)
        results.join(big, label="view")
    job.nodes["results"].run()
    fake.scan_log.clear()
    orchestrator = (
        SyncPipelineOrchestrator(join_key_pushdown=pushdown)
        if route == "sync"
        else AsyncPipelineOrchestrator(join_key_pushdown=pushdown)
    )
    start = time.perf_counter()
    job.run(orchestrator=orchestrator)
    seconds = time.perf_counter() - start
    rows = job.nodes["view"].as_table().num_rows
    assert rows == len(set(pairs)) * times, rows
    (scan,) = fake.scan_log
    return seconds, scan.rows_read, scan.range_rows


DEFAULT_TIMES = 50


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--times", type=int, default=DEFAULT_TIMES)
    parser.add_argument("--route", choices=("sync", "async"), default="sync")
    parser.add_argument(
        "--pairs", nargs="+", type=int, default=[1, 16, 256, 1024, 2048, 4096]
    )
    parser.add_argument("--respect-thresholds", action="store_true")
    args = parser.parse_args()
    times: int = args.times
    warnings.simplefilter("ignore")
    if not args.respect_thresholds:
        # Force the pushed scan to measure the cost beyond the production thresholds.
        key_demand.MAX_KEY_TUPLES = 10**9
        key_demand.MAX_KEY_ROWS = 10**9
    fake.scan_batch_rows = 65536
    table = _table(times)
    every = [(f"g{g:03d}", u) for g in range(GROUPS) for u in range(UNITS)]
    rng = random.Random(2256)
    with (
        tempfile.TemporaryDirectory() as directory,
        fake.install(Path(directory) / "spiral"),
    ):
        made = fake.ExternalProject("p")
        made.create_table(
            "default.big",
            key_schema=[table.schema.field(n) for n in ("group", "unit", "t")],
        ).write(table)
        fake.migrate("p", {"big": table.schema})
        print(
            f"table: {table.num_rows} rows ({GROUPS} groups x {UNITS} units x "
            f"{times} times), key (group, unit, t); route {args.route}"
        )
        print("pairs  off_s  on_s  off_rows_read  on_rows_read  on_range_rows")
        for count in args.pairs:
            pairs = rng.sample(every, count)
            off = _run(pairs, False, args.route, times)
            on = _run(pairs, True, args.route, times)
            print(
                f"{count:5d}  {off[0]:5.2f}  {on[0]:5.2f}  {off[1]:13d}  "
                f"{on[1]:12d}  {on[2]:13d}"
            )


if __name__ == "__main__":
    main()
