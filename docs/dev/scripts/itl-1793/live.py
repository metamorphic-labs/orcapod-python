"""Live, read-only: iterate tutorial tables; dump every datagram and time iter_data."""

import hashlib
import pickle
import sys
import time
import warnings
import os

from orcapod.sources import SpiralDBTableSource

warnings.simplefilter("ignore")

PROJECT = os.environ["LIVE_PROJECT"]
out = {}
timings = {}
for table in sys.argv[2].split(","):
    src = SpiralDBTableSource(PROJECT, table, max_rows=None)
    t0 = time.perf_counter()
    src.as_table()
    read = time.perf_counter() - t0
    # Rows must be identical: one digest per datagram over every view of it.
    digests = []
    t0 = time.perf_counter()
    rows = list(src.iter_data())
    first_iter = time.perf_counter() - t0
    t0 = time.perf_counter()
    for tag, data in rows:
        tag.as_dict()
        data.as_dict()
    as_dict_t = time.perf_counter() - t0
    for tag, data in rows:
        h = hashlib.sha256()
        for dg in (tag, data):
            for part in (
                repr(dg.as_dict(all_info=True)),
                dg.as_table(all_info=True).schema.to_string(
                    show_field_metadata=True, show_schema_metadata=True
                ),
                repr(dg.as_table(all_info=True).to_pylist()),
                dg.content_hash().to_string(),
                dg.data_context_key,
            ):
                h.update(part.encode())
        h.update(repr(tag.system_tags()).encode())
        h.update(repr(data.source_info()).encode())
        digests.append(h.hexdigest())
    # End-to-end timing of iter_data plus as_dict on a fresh source object: a
    # SpiralDBTableSource does not cache rows, so iter_data scans the table again
    # after as_table(); the time includes that scan, iteration and conversion.
    best = None
    for _ in range(3):
        s2 = SpiralDBTableSource(PROJECT, table, max_rows=None)
        s2.as_table()
        t0 = time.perf_counter()
        for tag, data in s2.iter_data():
            tag.as_dict()
            data.as_dict()
        el = time.perf_counter() - t0
        best = el if best is None else min(best, el)
    out[table] = digests
    timings[table] = dict(
        rows=len(rows),
        read_s=read,
        iter_s=first_iter,
        as_dict_s=as_dict_t,
        iter_plus_as_dict_best_s=best,
    )
    print(table, timings[table], flush=True)
pickle.dump({"digests": out, "timings": timings}, open(sys.argv[1], "wb"))
