"""Evidence for the ITL-1786 spec: what an Arrow table loses on a trip through Polars.

Run with ``uv run python docs/dev/scripts/itl_1786_polars_round_trip.py``. Each line
shows an input column's Arrow field, the field after ``pl.from_arrow(...).to_arrow()``,
and whether type and values survive. A ``decimal256`` column is tried in a child
process, because Polars panics on it (a panic is not an exception a caller can catch
reliably). The last lines show how a plain Polars join matches ``-0.0`` and NaN keys.
"""

from __future__ import annotations

import subprocess
import sys

import polars as pl
import pyarrow as pa


class _Logical(pa.ExtensionType):
    """A stand-in for an Orcapod logical type: storage plus an identifier."""

    def __init__(self) -> None:
        super().__init__(pa.large_string(), "orcapod.example")

    def __arrow_ext_serialize__(self) -> bytes:
        return b'{"value_hash":"stored","version":1}'

    @classmethod
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> _Logical:
        return _Logical()


def _cases() -> dict[str, pa.Table]:
    # The pyarrow stubs ask for the deprecated PyExtensionType; ExtensionType is right.
    pa.register_extension_type(_Logical())  # pyright: ignore[reportArgumentType]
    return {
        "date64 off midnight": pa.table({"x": pa.array([86_400_123], pa.date64())}),
        "non-null top-level field": pa.table(
            {"x": pa.array([1], pa.int8())},
            schema=pa.schema([pa.field("x", pa.int8(), nullable=False)]),
        ),
        "non-null list item": pa.table(
            {
                "x": pa.array(
                    [[1]], pa.large_list(pa.field("item", pa.int64(), nullable=False))
                )
            }
        ),
        "map": pa.table(
            {"x": pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64()))}
        ),
        "logical (extension) type": pa.table(
            {
                "x": pa.ExtensionArray.from_storage(
                    _Logical(), pa.array(["a"], pa.large_string())
                )
            }
        ),
        "-0.0": pa.table({"x": pa.array([-0.0], pa.float64())}),
        "large_string": pa.table({"x": pa.array(["a"], pa.large_string())}),
    }


def main() -> None:
    for name, table in _cases().items():
        frame = pl.from_arrow(table)
        assert isinstance(frame, pl.DataFrame)
        back = frame.to_arrow()
        same = back.schema.field(0) == table.schema.field(0)
        print(
            f"{name}: {table.schema.field(0)} -> {back.schema.field(0)}; "
            f"field equal: {same}; values {table.column(0).to_pylist()} -> "
            f"{back.column(0).to_pylist()}"
        )
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            "import decimal, polars as pl, pyarrow as pa; "
            "pl.from_arrow(pa.table({'x': pa.array([decimal.Decimal('1.5')], "
            "pa.decimal256(40, 1))}))",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    panicked = "panicked" in child.stderr
    print(f"decimal256: child exit {child.returncode}; Polars panicked: {panicked}")
    left = pl.DataFrame({"k": [-0.0], "a": [1]})
    right = pl.DataFrame({"k": [0.0], "b": [2]})
    print(f"plain Polars join, -0.0 against 0.0: {left.join(right, on='k').height} row")
    left = pl.DataFrame({"k": [float("nan")], "a": [1]})
    right = pl.DataFrame({"k": [float("nan")], "b": [2]})
    print(f"plain Polars join, NaN against NaN: {left.join(right, on='k').height} rows")


if __name__ == "__main__":
    main()
