"""A row's data values are converted when, and only when, that row's data is read.

Iterating a stream converts the small columns of its rows (system tags, meta, source
info) a window of rows at a time (ITL-1793), but never a row's data values: those can
be wide (a binary column of a megabyte a row), and converting them can run user code
(a user class's constructor). Reading one row's data converts that row's data only, as
it did before the windows: memory follows the rows read, not the width of a window,
and no constructor runs for a row nobody read.
"""

from __future__ import annotations

import tracemalloc
from dataclasses import dataclass
from typing import Any, ClassVar

import numpy as np
import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    PipelineJob,
    SyncPipelineOrchestrator,
)
from orcapod.sources import ArrowTableSource, DictSource

ROW_BYTES = 256 * 1024
ROWS = 300


def _wide_table(keys: list[int]) -> pa.Table:
    """A keyed table with one binary column of ``ROW_BYTES`` distinct bytes a row.

    Built from Arrow buffers, so no Python ``bytes`` object exists for a row until
    one is converted.
    """
    n = len(keys)
    data = np.zeros(n * ROW_BYTES, np.uint8)
    for j, k in enumerate(keys):
        data[j * ROW_BYTES : j * ROW_BYTES + 8] = np.frombuffer(
            np.int64(k).tobytes(), np.uint8
        )
    offsets = np.arange(n + 1, dtype=np.int64) * ROW_BYTES
    blobs = pa.Array.from_buffers(
        pa.large_binary(),
        n,
        # No validity buffer: the stub does not allow the ``None`` Arrow takes.
        [None, pa.py_buffer(offsets.tobytes()), pa.py_buffer(data.tobytes())],  # pyright: ignore[reportArgumentType]
    )
    return pa.table(
        {"k": pa.array(keys, pa.int64()), "blob": blobs},
        schema=pa.schema(
            [
                pa.field("k", pa.int64(), nullable=False),
                pa.field("blob", pa.large_binary(), nullable=False),
            ]
        ),
    )


def _wide_source(table: pa.Table) -> ArrowTableSource:
    return ArrowTableSource(
        table,
        tag_columns=["k"],
        record_id_columns=["k"],
        tag_only_columns=True,
        source_id="wide",
    )


def test_reading_one_rows_data_converts_that_row_only() -> None:
    """One row's data read from a stream of wide rows costs about one row."""
    source = _wide_source(_wide_table(list(range(ROWS))))
    _ = source.as_table()
    tracemalloc.start()
    try:
        rows = list(source.iter_data())
        assert len(rows[0][1]["blob"]) == ROW_BYTES
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    # A window of rows would be ROWS * ROW_BYTES (75 MB); one row is 0.25 MB.
    assert peak < 8 * ROW_BYTES, peak


@pytest.mark.parametrize(
    "orchestrator",
    [SyncPipelineOrchestrator, AsyncPipelineOrchestrator],
    ids=["sync", "async"],
)
@pytest.mark.parametrize("new_key", [0, ROWS - 1], ids=["first", "last"])
def test_an_incremental_run_over_wide_rows_converts_the_new_row_only(
    new_key: int, orchestrator: type
) -> None:
    """A job run that adds one row to wide stored rows reads about one row's data.

    The first run stores every row but one; a second job over the same database
    computes the one new row, and reads no other row's data.
    """

    @function_pod(output_keys=["size"])
    def size(blob: bytes) -> int:
        return len(blob)

    database = InMemoryArrowDatabase()

    def run(table: pa.Table) -> None:
        job = PipelineJob(name="wide", database=database)
        with job:
            size.pod(_wide_source(table), label="size")
        job.run(orchestrator=orchestrator())

    run(_wide_table([k for k in range(ROWS) if k != new_key]))
    every_row = _wide_table(list(range(ROWS)))
    tracemalloc.start()
    try:
        run(every_row)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    # A window of rows would be up to ROWS * ROW_BYTES (75 MB). The run's own
    # bookkeeping is a few megabytes whatever the width of a row.
    assert peak < 16 * 1024 * 1024, peak


@dataclass
class Counted:
    """A user class that counts its constructions and refuses one value."""

    value: int
    constructed: ClassVar[list[int]] = []
    refused: ClassVar[int] = -1

    def __post_init__(self) -> None:
        Counted.constructed.append(self.value)
        if self.value == Counted.refused:
            raise ValueError(f"refused {self.value}")


ROWS_OF_USER_CLASS = 2100


@pytest.fixture
def counted_source() -> DictSource:
    """``ROWS_OF_USER_CLASS`` rows of a ``Counted`` column, constructions reset."""
    rows: list[dict[str, Any]] = [
        {"k": i, "item": Counted(i)} for i in range(ROWS_OF_USER_CLASS)
    ]
    source = DictSource(
        rows,
        tag_columns=["k"],
        record_id_columns=["k"],
        tag_only_columns=True,
        source_id="counted",
    )
    _ = source.as_table()
    Counted.constructed.clear()
    Counted.refused = -1
    return source


def test_no_constructor_runs_for_a_row_not_read(counted_source: DictSource) -> None:
    """Breaking out after one row's data constructs that row's value only."""
    for tag, data in counted_source.iter_data():
        assert tag["k"] == 0
        assert data["item"] == Counted(0)
        break
    # The row's own value, then the one the assertion built.
    assert Counted.constructed == [0, 0]


def test_reading_tags_constructs_no_data_value(counted_source: DictSource) -> None:
    """Every row's tags, system tags, source info and hash read, no data value."""
    for tag, data in counted_source.iter_data():
        _ = tag.as_dict(), tag.system_tags(), data.source_info(), data.content_hash()
        _ = data.as_table()
    assert Counted.constructed == []


def test_rows_read_out_of_order_construct_those_rows_only(
    counted_source: DictSource,
) -> None:
    """Rows of several windows read in any order construct exactly their values."""
    rows = list(counted_source.iter_data())
    picked = [2099, 3, 1024, 1023, 0, 2048]
    for i in picked:
        assert rows[i][1].as_dict()["item"].value == i
    assert Counted.constructed == picked


def test_a_function_pod_constructs_the_values_of_the_rows_it_reads(
    counted_source: DictSource,
) -> None:
    """The first output of a function pod constructs its own input's value only."""

    @function_pod(output_keys=["value"])
    def value_of(item: Counted) -> int:
        return item.value

    stream = value_of.pod(counted_source)
    _, first = next(iter(stream.iter_data()))
    assert first["value"] == 0
    assert Counted.constructed == [0]


def test_a_refused_value_raises_at_its_own_row(counted_source: DictSource) -> None:
    """A constructor that raises does so at its row; every other row reads."""
    Counted.refused = 1500
    rows = list(counted_source.iter_data())
    for i in [0, 1499, 1501, 2099]:
        assert rows[i][1]["item"].value == i
    with pytest.raises(ValueError, match="refused 1500"):
        _ = rows[1500][1]["item"]
    assert Counted.constructed == [0, 1499, 1501, 2099, 1500]
