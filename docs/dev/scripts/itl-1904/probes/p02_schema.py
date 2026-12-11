"""Probe 2: schema round trip (field metadata, schema metadata, nested non-null flags,
extension metadata) and type acceptance (null struct, fixed_size_binary, duration, ...)."""

import pyarrow as pa
from common import client, create, project, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
base = f"arbor_study_{S}"


def show(label, sch):
    print(f"--- {label}")
    print("  schema.metadata:", sch.metadata)
    for f in sch:
        print("  ", repr(f.name), f.type, "nullable=", f.nullable, "md=", f.metadata)
        t = f.type
        if (
            pa.types.is_large_list(t)
            or pa.types.is_list(t)
            or pa.types.is_fixed_size_list(t)
        ):
            vf = t.value_field
            print(
                "      item:",
                vf.name,
                vf.type,
                "nullable=",
                vf.nullable,
                "md=",
                vf.metadata,
            )
        if pa.types.is_struct(t):
            for i in range(t.num_fields):
                sf = t.field(i)
                print(
                    "      child:",
                    sf.name,
                    sf.type,
                    "nullable=",
                    sf.nullable,
                    "md=",
                    sf.metadata,
                )


item = pa.field("item", pa.int64(), nullable=False, metadata={b"item_md": b"1"})
child_nn = pa.field("a", pa.int64(), nullable=False, metadata={b"child_md": b"x"})
child_n = pa.field("b", pa.large_string(), nullable=True)
schema = pa.schema(
    [
        pa.field(
            "id",
            pa.large_string(),
            nullable=False,
            metadata={
                b"field_md": b"hello",
                b"ARROW:extension:name": b"orcapod.study",
                b"ARROW:extension:metadata": b'{"value_hash":"stored","version":1}',
            },
        ),
        pa.field("lst", pa.large_list(item), nullable=True),
        pa.field("st", pa.struct([child_nn, child_n]), nullable=False),
        pa.field("plain", pa.int32(), nullable=True, metadata={b"k": b"v"}),
    ],
    metadata={b"schema_md": b"top", b"orcapod": b'{"x":1}'},
)
data = pa.table(
    {
        "id": pa.array(["r0", "r1"], pa.large_string()),
        "lst": pa.array([[1, 2], None], pa.large_list(item)),
        "st": pa.array(
            [{"a": 1, "b": "x"}, {"a": 2, "b": None}], pa.struct([child_nn, child_n])
        ),
        "plain": pa.array([1, None], pa.int32()),
    },
    schema=schema,
)
show("written", data.schema)
r = try_("create schema table", lambda: create(c, f"{base}_schema", data))
if not isinstance(r, Exception):
    t, h = r
    show("Table.schema()", t.schema())
    show("scan().schema()", t.scan().schema())
    back = t.to_arrow()
    show("to_arrow().schema", back.schema)
    print("values equal:", back.to_pylist() == data.to_pylist())
    # Does an append with a different field metadata / nullability get refused?
    data2 = data.replace_schema_metadata(None)
    try_(
        "append same rows without schema metadata",
        lambda: t.append(data2).schema().metadata,
    )
    data3 = data.cast(pa.schema([f.remove_metadata() for f in data.schema]))
    try_(
        "append same rows without field metadata",
        lambda: t.append(data3).schema().field("id").metadata,
    )
    try_(
        "append row with null in non-null 'id'",
        lambda: t.append(
            pa.table(
                {
                    "id": pa.array([None], pa.large_string()),
                    "lst": pa.array([None], pa.large_list(item)),
                    "st": pa.array(
                        [{"a": 3, "b": None}], pa.struct([child_nn, child_n])
                    ),
                    "plain": pa.array([None], pa.int32()),
                }
            )
        ),
    )

# Type acceptance: one table per case, so one refusal does not hide another.
cases = {
    "null_struct_value": pa.table(
        {"s": pa.array([{"a": 1}, None], pa.struct([pa.field("a", pa.int64())]))}
    ),
    "struct_nonnull_field_null_child": pa.table(
        {"s": pa.array([{"a": None}], pa.struct([pa.field("a", pa.int64())]))}
    ),
    "fixed_size_binary": pa.table(
        {"b": pa.array([b"0123456789abcdef"] * 2, pa.binary(16))}
    ),
    "duration_us": pa.table({"d": pa.array([1, 2], pa.duration("us"))}),
    "large_binary": pa.table({"b": pa.array([b"\x00\x01", b""], pa.large_binary())}),
    "timestamp_us_utc": pa.table({"t": pa.array([0, 1], pa.timestamp("us", tz="UTC"))}),
    "timestamp_ns": pa.table({"t": pa.array([0, 1], pa.timestamp("ns"))}),
    "date32": pa.table({"d": pa.array([0, 1], pa.date32())}),
    "date64": pa.table({"d": pa.array([0, 86400000], pa.date64())}),
    "time64_ns": pa.table({"t": pa.array([0, 1], pa.time64("ns"))}),
    "decimal128": pa.table({"d": pa.array([1, 2], pa.decimal128(10, 2))}),
    "decimal256": pa.table({"d": pa.array([1, 2], pa.decimal256(50, 2))}),
    "float16": pa.table({"f": pa.array([1.0, 2.0], pa.float16())}),
    "uint64": pa.table({"u": pa.array([2**64 - 1, 0], pa.uint64())}),
    "int8": pa.table({"i": pa.array([1, -1], pa.int8())}),
    "map": pa.table(
        {"m": pa.array([[("a", 1)], []], pa.map_(pa.large_string(), pa.int64()))}
    ),
    "fixed_size_list": pa.table(
        {"f": pa.array([[1, 2], [3, 4]], pa.list_(pa.int64(), 2))}
    ),
    "nested_large_list": pa.table(
        {"n": pa.array([[[1], []], []], pa.large_list(pa.large_list(pa.int64())))}
    ),
    "null_type": pa.table({"n": pa.array([None, None], pa.null())}),
    "dictionary": pa.table({"d": pa.array(["a", "b"]).dictionary_encode()}),
    "string_view": pa.table({"s": pa.array(["a", "b"], pa.string_view())}),
    "bool": pa.table({"b": pa.array([True, None])}),
    "list_of_struct_null": pa.table(
        {
            "l": pa.array(
                [[{"a": 1}, None]],
                pa.large_list(pa.struct([pa.field("a", pa.int64())])),
            )
        }
    ),
}
for name, tbl in cases.items():
    r = try_(f"type {name}: create", lambda: create(c, f"{base}_type_{name}", tbl))
    if not isinstance(r, Exception):
        t, _ = r
        back = try_(f"type {name}: read back", lambda: t.to_arrow())
        if not isinstance(back, Exception):
            print(
                f"    written type={tbl.schema.field(0).type} nullable={tbl.schema.field(0).nullable} | stored type={t.schema().field(0).type} nullable={t.schema().field(0).nullable} | read type={back.schema.field(0).type}"
            )
            print(
                f"    values equal: {back.to_pylist() == tbl.to_pylist()}  read={back.to_pylist()}"
            )
