"""Probe 8: which column names (top level and struct fields) arbor accepts and keeps."""

import pyarrow as pa
from common import client, create, project, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"
names = {
    "orcapod_system_tag": "_tag_source_id::0123abcd:0",
    "double_underscore": "__record_id",
    "colon": "a:b",
    "dot": "a.b",
    "slash": "a/b",
    "at": "a@b",
    "space": "a b",
    "unicode": "ünï",
    "upper": "Abc",
    "len255": "x" * 255,
    "len256": "y" * 256,
    "len1000": "z" * 1000,
    "empty": "",
    "control": "a\tb",
    "quote": 'a"b',
    "spiral_reserved": "_spiral_row_id",
}
for label, n in names.items():
    tbl = pa.table({n: pa.array([1], pa.int64())})
    r = try_(
        f"top-level {label} ({n[:40]!r}, {len(n.encode())} bytes)",
        lambda: create(c, f"{base}_col_{label}", tbl),
    )
    if not isinstance(r, Exception):
        print("    kept name:", r[0].to_arrow().schema.names[0] == n)
st = pa.table(
    {
        "s": pa.array(
            [{"a.b": 1, "_tag_x::y": 2}],
            pa.struct([pa.field("a.b", pa.int64()), pa.field("_tag_x::y", pa.int64())]),
        )
    }
)
r = try_(
    "struct fields 'a.b' and '_tag_x::y'", lambda: create(c, f"{base}_col_struct", st)
)
if not isinstance(r, Exception):
    print("    read:", r[0].to_arrow().schema)
dup = pa.Table.from_arrays([pa.array([1]), pa.array([2])], names=["d", "d"])
try_("duplicate column names", lambda: create(c, f"{base}_col_dup", dup))
case = pa.table({"Q": [1], "q": [2]})
try_("names differing only by case", lambda: create(c, f"{base}_col_case", case))
wide = pa.table({f"c{i}": pa.array([i], pa.int64()) for i in range(2000)})
try_("2000 columns", lambda: create(c, f"{base}_col_wide", wide)[0].schema().__len__())
