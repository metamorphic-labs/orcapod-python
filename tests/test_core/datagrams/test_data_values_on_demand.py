"""A row's data values are converted when, and only when, that row's data is read.

Iterating a stream converts system tags and source info a window of rows at a
time (ITL-1793). Metadata and data can contain wide values and run user code
during conversion. Metadata is converted as each row is built and data when
its Python values are read, so allocations and constructor calls follow the
rows that are used.
"""

from __future__ import annotations

import gc
import inspect
import sys
import tracemalloc
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Event
from types import FrameType
from typing import Any, ClassVar, cast

import numpy as np
import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.contexts import get_default_context
from orcapod.core.datagrams import Data
from orcapod.core.datagrams.datagram import ROW_VALUES_WINDOW, _RowValues
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.logical_types.identifier import LogicalTypeIdentifierError
from orcapod.logical_types.registry import make_arrow_extension_type
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    PipelineJob,
    SyncPipelineOrchestrator,
)
from orcapod.sources import ArrowTableSource, DictSource
from orcapod.system_constants import constants
from orcapod.types import DataValue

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


def test_first_row_of_stream_with_wide_metadata_converts_its_own_metadata() -> None:
    """Building a row materializes about one row's worth of wide metadata."""
    meta_name = f"{constants.META_PREFIX}payload"
    table = _wide_table(list(range(ROWS))).rename_columns(["k", meta_name])
    table = table.append_column("value", pa.array([0.25] * ROWS))
    stream = ArrowTableStream._from_derived_table(table, tag_columns=["k"])

    tracemalloc.start()
    try:
        rows = stream.iter_data()
        _, data = next(rows)
        payload = data.get_meta_info()[meta_name]
        assert isinstance(payload, bytes)
        assert len(payload) == ROW_BYTES
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 8 * ROW_BYTES, peak


def test_unreadable_logical_identifier_raises_on_python_value_access() -> None:
    """The tag and Arrow view are available before data conversion is attempted."""
    storage_type = pa.large_string()
    factory = make_arrow_extension_type("orcapod.path", storage_type, b'{"version":1}')
    extension_type = cast("Callable[[], pa.ExtensionType]", factory)()
    items = pa.ExtensionArray.from_storage(
        extension_type, pa.array(["/synthetic/item"], storage_type)
    )
    stream = ArrowTableStream(pa.table({"k": [3], "item": items}), tag_columns=["k"])

    tag, data = next(stream.iter_data())
    assert tag.as_dict() == {"k": 3}
    assert data.as_table().column("item").equals(pa.chunked_array([items]))
    with pytest.raises(LogicalTypeIdentifierError):
        _ = data.as_dict()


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


def test_arrow_scalar_failure_precedes_user_conversion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All Arrow scalars are read before the first user constructor can run."""
    monkeypatch.setattr(Counted, "constructed", [])
    monkeypatch.setattr(Counted, "refused", -1)
    table = get_default_context().type_converter.python_dicts_to_arrow_table(
        [{"item": Counted(1)}], {"item": Counted}
    )
    table = table.append_column(
        "timestamp", pa.array([2**63 - 1], pa.timestamp("us", tz="UTC"))
    )
    Counted.constructed.clear()
    monkeypatch.setattr(Counted, "refused", 1)
    data = next(Data.rows_of(table))

    with pytest.raises(OverflowError):
        _ = data.as_dict()
    assert Counted.constructed == []


# --- What an unread row keeps alive -------------------------------------------------------

CHUNKS = 8
ROWS_PER_CHUNK = 4


def _chunked_wide_table() -> pa.Table:
    """``CHUNKS`` chunks of ``ROWS_PER_CHUNK`` wide rows, allocated by Arrow's pool.

    ``large_binary`` already, so a datagram's normalization copies nothing: every
    row's one-row table is a slice of its own chunk.
    """
    batches = [
        pa.record_batch(
            {
                "blob": pa.array(
                    [
                        bytes([c * ROWS_PER_CHUNK + r]) * ROW_BYTES
                        for r in range(ROWS_PER_CHUNK)
                    ],
                    pa.large_binary(),
                )
            }
        )
        for c in range(CHUNKS)
    ]
    return pa.Table.from_batches(batches)


def test_an_unread_row_keeps_only_its_own_chunk_alive() -> None:
    """A datagram kept unread does not keep the other chunks of its table alive.

    Each row converts its own data values when they are asked for; what it holds
    for that is its own one-row table (a slice of its chunk) and the converters,
    never the whole table. Discarding the table and every other row releases the
    other chunks.
    """
    before = pa.total_allocated_bytes()
    table = _chunked_wide_table()
    rows = list(Data.rows_of(table))
    kept = rows[5]
    del rows, table
    gc.collect()
    held = pa.total_allocated_bytes() - before
    # One chunk is ROWS_PER_CHUNK * ROW_BYTES (1 MB); the table is CHUNKS times that.
    assert held < 2 * ROWS_PER_CHUNK * ROW_BYTES, held
    assert kept.as_dict()["blob"] == bytes([5]) * ROW_BYTES


# --- Rows read from several threads at once -------------------------------------------


def test_two_readers_of_the_same_uncached_row_get_its_values() -> None:
    """Pause one reader just before the other fills the cache."""
    data = next(Data.rows_of(pa.table({"item": [1]})))
    ensure_data_dict = type(data)._ensure_data_dict
    lines, start = inspect.getsourcelines(ensure_data_dict)
    call_line = next(
        start + offset
        for offset, line in enumerate(lines)
        if "row_converter(self._data_table)" in line
    )
    poised, resume = Event(), Event()

    def trace(frame: FrameType, event: str, _arg: object) -> Callable[..., Any] | None:
        if frame.f_code is not ensure_data_dict.__code__:
            return None
        if event == "line" and frame.f_lineno == call_line:
            poised.set()
            assert resume.wait(timeout=5)
        return trace

    def first_reader() -> dict[str, DataValue]:
        sys.settrace(trace)
        try:
            return data.as_dict()
        finally:
            sys.settrace(None)

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(first_reader)
        try:
            assert poised.wait(timeout=5)
            assert data.as_dict() == {"item": 1}
        finally:
            resume.set()
        assert first.result(timeout=5) == {"item": 1}


def test_rows_of_several_windows_read_concurrently_give_their_own_values() -> None:
    """Threads reading rows of different windows at once each get their own row.

    Data values are converted per row from the row's own table; system tags and
    source info were converted a window at a time while the rows were built. No
    state is shared between rows that a concurrent read can see half changed.
    """
    n = 3 * ROW_VALUES_WINDOW + 7
    source = ArrowTableSource(
        pa.table(
            {
                "k": pa.array(range(n), pa.int64()),
                "v": pa.array([f"v{i}" for i in range(n)], pa.large_string()),
            }
        ),
        tag_columns=["k"],
        record_id_columns=["k"],
        tag_only_columns=True,
        source_id="threads",
    )
    rows = list(source.iter_data())
    # Interleave windows: each thread reads rows of every window.
    order = [
        i for j in range(ROW_VALUES_WINDOW) for i in range(j, n, ROW_VALUES_WINDOW)
    ]
    old = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(
                pool.map(
                    lambda i: (i, rows[i][0].as_dict(), rows[i][1].as_dict()), order
                )
            )
    finally:
        sys.setswitchinterval(old)
    for i, tag, data in results:
        assert tag == {"k": i}
        assert data == {"v": f"v{i}"}


def test_a_window_provider_called_concurrently_gives_each_row_its_values() -> None:
    """``_RowValues`` called from several threads at once never mixes windows.

    The window it holds is one immutable pair, start and values, replaced whole:
    a call that sees one window's start always reads that window's values. The
    provider is called only while rows are built; this holds even if it is not.
    """
    n = 4 * ROW_VALUES_WINDOW
    table = pa.table({"i": pa.array(range(n), pa.int64())})
    provider = _RowValues(table, lambda window: window.column("i").to_pylist())
    indices = [i for j in range(256) for i in range(j, n, ROW_VALUES_WINDOW)]
    old = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        for _ in range(5):
            with ThreadPoolExecutor(max_workers=8) as pool:
                got = list(pool.map(provider.row, indices))
            assert got == indices
    finally:
        sys.setswitchinterval(old)
