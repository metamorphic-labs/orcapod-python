"""Compare iter_data dumps: two runs of main (to find run-dependent streams) and the branch.

Usage: compare.py main1.pkl main2.pkl branch.pkl (written by diff_dump.py).

A stream whose dump is the same in both main runs must be identical on the branch, field
by field. A stream that differs between two runs of main (a function node whose rows are
cache hits or computed depending on timing, so its meta columns and result ids differ)
must be identical as a multiset of rows on every field that does not depend on that:
tags, data values, the default Arrow view, content hashes, context, and source info with
the result id masked.
"""

import collections
import pickle
import re
import sys

m1, m2, b = (pickle.load(open(p, "rb")) for p in sys.argv[1:4])
assert m1.keys() == m2.keys() == b.keys()
KEEP = ("dict", "table_schema", "table_values", "hash", "context")
RESULT_ID = re.compile(r"::[0-9a-f]{32}::")


def projected(rows):
    return collections.Counter(
        repr(sorted(t.items()))
        + repr([d[k] for k in KEEP])
        + RESULT_ID.sub("::<id>::", d["source_info"])
        for t, d in rows
    )


volatile = [n for n in m1 if m1[n] != m2[n]]
identical = [n for n in m1 if n not in volatile and m1[n] == b[n]]
differing = [n for n in m1 if n not in volatile and m1[n] != b[n]]
print(f"streams: {len(m1)}; rows: {sum(len(v) for v in m1.values())}")
print(f"field-by-field identical to main: {len(identical)}; differing: {differing}")
for n in volatile:
    ok_main = projected(m1[n]) == projected(m2[n])
    ok_branch = projected(b[n]) == projected(m1[n])
    print(
        f"run-dependent on main: {n}: main runs agree on the projection: {ok_main}; branch: {ok_branch}"
    )
