"""The SpiralDB fake's own decoding of what it is given (CodeRabbit on PR 595)."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from tests.test_databases import fake_spiral_sdk as fake


@pytest.mark.parametrize("kind", [pa.large_string(), pa.large_binary()])
def test_keyed_append_refuses_a_sliced_list_child(
    tmp_path: Path, kind: pa.DataType
) -> None:
    """Reject an empty string or binary list child with a nonzero Arrow offset."""
    ignored = b"prefix" if pa.types.is_large_binary(kind) else "prefix"
    empty_child = pa.array([ignored], type=kind).slice(1)
    lists = pa.LargeListArray.from_arrays(pa.array([0, 0, 0], pa.int64()), empty_child)
    rows = pa.table({"k": [1, 2], "lists": lists})
    with fake.install(tmp_path):
        table = (
            fake.FakeClient()
            .project("p")
            .create_keyed_table(
                "d", "lists", pa.schema([pa.field("k", pa.int64(), nullable=False)])
            )
        )
        with pytest.raises(fake.SpiralError, match="sliced list child"):
            _ = table.append(rows)


def test_a_run_end_encoded_slice_expands_only_its_own_rows() -> None:
    """Every slice decodes to its own values, and a slice of one row of a run of two
    billion values builds one index, not one per value of the run."""
    small = pa.RunEndEncodedArray.from_arrays(
        pa.array([3, 5, 9], pa.int32()), pa.array(["a", "b", "c"])
    )
    for offset in range(10):
        for length in range(10 - offset):
            piece: Any = small.slice(offset, length)
            assert fake._decoded(piece).to_pylist() == piece.to_pylist()  # pyright: ignore[reportPrivateUsage]
    huge = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2**31 - 1], pa.int32()), pa.array(["a", "b"])
    )
    last = huge.slice(2**31 - 2, 1)
    assert fake._run_indices(last) == [1]  # pyright: ignore[reportPrivateUsage]
    assert fake._decoded(last).to_pylist() == ["b"]  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("offset", [0, 1])
def test_a_zero_width_fixed_size_list_of_dictionaries_keeps_its_rows(
    offset: int,
) -> None:
    """A fixed-size list of size 0 has no values to count its rows by: it is rebuilt
    from its buffers, rows and nulls kept."""
    arrow_type = pa.list_(pa.dictionary(pa.int8(), pa.string()), 0)
    given: Any = pa.array([[], None, [], []], arrow_type).slice(offset)
    got = fake._deep_decoded(given)  # pyright: ignore[reportPrivateUsage]
    assert len(got) == len(given)
    assert got.to_pylist() == given.to_pylist()
    assert got.type == pa.list_(pa.string(), 0)


@pytest.mark.parametrize(
    "encoded",
    [
        pa.dictionary(pa.int8(), pa.string()),
        pa.run_end_encoded(pa.int32(), pa.string()),
    ],
)
def test_an_encoded_column_with_no_chunk_is_written_as_no_rows(
    tmp_path: Path, encoded: Any
) -> None:
    """CodeRabbit on PR 691 (fake_spiral_sdk.py:610): a dictionary or run-end encoded
    column with no chunk at all (``Table.from_batches([], schema)``) is decoded to its
    values' type, as one with rows is, and the write stores no rows."""
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        table = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        schema = pa.schema(
            [pa.field("k", pa.large_string(), False), pa.field("v", encoded)]
        )
        rows = pa.Table.from_batches([], schema=schema)
        assert rows.column("v").num_chunks == 0
        writer = table.writer()
        writer.append(rows)
        (staged,) = writer._parts  # pyright: ignore[reportPrivateUsage]
        assert staged.num_rows == 0
        assert staged.schema.field("v").type == pa.string()  # its values' type
        written = table.append(rows)
        assert written.scan().to_table().num_rows == 0


@pytest.mark.parametrize("writers", [2, 8])
def test_concurrent_upserts_of_different_keys_are_all_kept(
    tmp_path: Path, writers: int
) -> None:
    # The service applies each upsert to the latest rows at once (ITL-2257): writers
    # on several threads, each through its own client, all keep their keys.
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        _ = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        barrier = threading.Barrier(writers)
        errors: list[BaseException] = []

        def write(position: int) -> None:
            try:
                table = fake.FakeClient().keyed_table("p", "d", "t")
                _ = barrier.wait(timeout=30)
                for round_number in range(5):
                    _ = table.append(
                        pa.table({"k": [f"{position}-{round_number}"], "v": [position]})
                    )
            except BaseException as error:  # noqa: BLE001  # reported below
                errors.append(error)

        threads = [threading.Thread(target=write, args=(p,)) for p in range(writers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        assert not errors
        rows = fake.FakeClient().keyed_table("p", "d", "t").scan(["k"]).to_table()
    assert sorted(str(k) for k in rows["k"].to_pylist()) == sorted(
        f"{p}-{r}" for p in range(writers) for r in range(5)
    )
