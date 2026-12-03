import sys
import time
import warnings

import pyarrow as pa
from orcapod.core.sources import ArrowTableSource

warnings.simplefilter("ignore")

N = int(sys.argv[1]) if len(sys.argv) > 1 else 63000
t = pa.table(
    {
        "session": pa.array([f"s{i % 7}" for i in range(N)], pa.large_string()),
        "trial": pa.array(range(N), pa.int64()),
        "x": pa.array([float(i) for i in range(N)], pa.float64()),
        "y": pa.array([i % 3 for i in range(N)], pa.int32()),
        "blob": pa.array([b"ab" * 10 for _ in range(N)], pa.large_binary()),
    }
)
src = ArrowTableSource(
    t,
    tag_columns=["session", "trial"],
    record_id_columns=["session", "trial"],
    tag_only_columns=True,
    source_id="bench",
)
src.as_table()
best = []
n = 0
for _ in range(3):
    src2 = ArrowTableSource(
        t,
        tag_columns=["session", "trial"],
        record_id_columns=["session", "trial"],
        tag_only_columns=True,
        source_id="bench",
    )
    src2.as_table()
    t0 = time.perf_counter()
    n = sum(1 for _ in src2.iter_data())
    best.append(time.perf_counter() - t0)
print(f"rows={n} iter_data best={min(best):.3f}s per-row={min(best) / n * 1e6:.1f}us")
if "--prof" in sys.argv:
    import cProfile
    import pstats

    src3 = ArrowTableSource(
        t,
        tag_columns=["session", "trial"],
        record_id_columns=["session", "trial"],
        tag_only_columns=True,
        source_id="bench",
    )
    src3.as_table()
    cProfile.run("sum(1 for _ in src3.iter_data())", "p.out")
    pstats.Stats("p.out").sort_stats("cumulative").print_stats(30)


def consume(s):
    t0 = time.perf_counter()
    n = 0
    for tag, data in s.iter_data():
        tag.as_dict()
        data.as_dict()
        n += 1
    return time.perf_counter() - t0


ts = []
for _ in range(3):
    s4 = ArrowTableSource(
        t,
        tag_columns=["session", "trial"],
        record_id_columns=["session", "trial"],
        tag_only_columns=True,
        source_id="bench",
    )
    s4.as_table()
    ts.append(consume(s4))
print(f"iter_data+as_dict best={min(ts):.3f}s per-row={min(ts) / N * 1e6:.1f}us")
