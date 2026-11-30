"""SpiralDB columns stored in a Vortex encoding are presented as entry references (ITL-1789).

A column stored as ``vortex.turboquant`` (a lossy quantized vector), at the top level or
as a field of a struct column, used to make ``SpiralDBTableSource`` refuse the whole
table. It is now presented as a column of ``SpiralDBEntry`` references: the scan does
not read it, every other column reads exactly as from a table without it, and
``SpiralDBEntry.read`` returns the stored value through spiral-sdk.

The encoded field reproduces the layout SpiralDB reports for ``vortex.turboquant``
(``ARROW:extension:name`` and base64 parameters over a struct of blocks of a norm and
codes) with synthetic values, through the disk-backed fake
(``tests/test_databases/fake_spiral_sdk.py``, rules ``vortex`` and ``key-range``).
"""

from __future__ import annotations

import asyncio
import datetime
import warnings
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.core.sources import SpiralDBTableSource
from orcapod.errors import InputValidationError, ProvisionalHashWarning
from orcapod.logical_types.provisional import reset_provisional_warnings
from orcapod.logical_types.spiraldb_entry_type import (
    LogicalSpiralDBEntry,
    SpiralDBEntry,
)
from orcapod.system_constants import constants
from tests.test_databases import fake_spiral_sdk

_PROJECT = "test-project-123456"
_DIMENSIONS = 4

_ENCODING = {
    b"ARROW:extension:name": b"vortex.turboquant",
    b"ARROW:extension:metadata": b"CAkQBBgIICooAzIBQA==",
}
"""The field metadata SpiralDB reports for an encoded column (synthetic parameters)."""

_STORAGE = pa.struct(
    [
        pa.field(
            "block_0",
            pa.struct(
                [
                    pa.field("norms", pa.float32()),
                    pa.field(
                        "codes",
                        pa.list_(pa.field("item", pa.uint8(), False), _DIMENSIONS),
                    ),
                ]
            ),
        )
    ]
)
"""The storage SpiralDB reports for a TurboQuant column of ``_DIMENSIONS`` dimensions."""

_TIMES = [
    datetime.datetime(2026, 1, 1, 12, 0, 1, tzinfo=datetime.timezone.utc),
    datetime.datetime(2026, 1, 2, 0, 0, 0, 5, tzinfo=datetime.timezone.utc),
    datetime.datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=datetime.timezone.utc),
]
"""Key times; with ``_plain_rows``' units the rows are written in key order, which is
the order the table stores them in and the order of ``_encoded_values``."""


def _encoded_values(seed: int) -> pa.StructArray:
    """Return three synthetic encoded values: a norm and codes per row."""
    codes = pa.array(
        [[(seed + row + i) % 256 for i in range(_DIMENSIONS)] for row in range(3)],
        pa.list_(pa.field("item", pa.uint8(), False), _DIMENSIONS),
    )
    norms = pa.array([1.5 + seed, 2.25 + seed, 0.125 + seed], pa.float32())
    block = pa.StructArray.from_arrays([norms, codes], fields=list(_STORAGE[0].type))
    return pa.StructArray.from_arrays([block], fields=list(_STORAGE))


def _plain_rows() -> pa.Table:
    """Return the rows every table here holds: two key columns and two data columns."""
    return pa.table(
        {
            "unit": pa.array(["u1", "u1", "u2"], pa.large_string()),
            "time": pa.array(_TIMES, pa.timestamp("us", tz="UTC")),
            "rate": pa.array([0.5, 1.5, 2.5], pa.float64()),
            "label": pa.array(["a", "b", "c"], pa.large_string()),
        }
    )


def _key_schema() -> pa.Schema:
    """Return the composite primary key: a string and a zoned timestamp, in that order."""
    rows = _plain_rows()
    return pa.schema([rows.schema.field("unit"), rows.schema.field("time")])


def _make_tables() -> dict[str, Any]:
    """Create ``encoded`` (with a top-level and a struct-field encoded column) and
    ``plain`` (the same rows without them); return the encoded columns' stored values."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    plain = project.create_table("default.plain", key_schema=_key_schema())
    plain.write(_plain_rows())
    encoded = project.create_table("default.encoded", key_schema=_key_schema())
    encoded.write(_plain_rows())
    top = _encoded_values(0)
    encoded.write_encoded(
        "vector", top, pa.field("vector", _STORAGE, metadata=_ENCODING)
    )
    inner = _encoded_values(7)
    holder = pa.StructArray.from_arrays(
        [inner, pa.array([10, 20, 30], pa.int64())],
        fields=[
            pa.field("model_a", _STORAGE, metadata=_ENCODING),
            pa.field("count", pa.int64()),
        ],
    )
    encoded.write_encoded("embeddings", holder, pa.field("embeddings", holder.type))
    return {"vector": top, "embeddings": holder}


@pytest.fixture(autouse=True)
def fake_spiral(tmp_path: Path):
    """Route every source in this module to a fresh fake SpiralDB."""
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        yield


@pytest.fixture
def stored() -> dict[str, Any]:
    """The two tables, and the encoded columns' stored values."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return _make_tables()


def _source(name: str = "encoded", **kwargs: Any) -> SpiralDBTableSource:
    """Return a source over table ``name``, warnings silenced."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return SpiralDBTableSource(_PROJECT, name, tag_only_columns=True, **kwargs)


def _table(source: SpiralDBTableSource, **kwargs: Any) -> pa.Table:
    """Return ``source.as_table`` with warnings silenced."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return source.as_table(**kwargs)


def _values(table: pa.Table, column: str) -> list[Any]:
    """Return a column's values as Python values."""
    return list(table.column(column).to_pylist())


def _entries(table: pa.Table, column: str) -> list[SpiralDBEntry]:
    """Return a reference column's values as ``SpiralDBEntry`` objects."""
    return [LogicalSpiralDBEntry().storage_to_python(v) for v in _values(table, column)]


def _record_ids(table: pa.Table) -> list[Any]:
    """Return the record-id system tag's values."""
    (name,) = [
        n
        for n in table.column_names
        if n.startswith(f"{constants.SYSTEM_TAG_PREFIX}record_id")
    ]
    return _values(table, name)


def test_encoded_columns_are_presented_as_references(stored: dict[str, Any]):
    """A top-level encoded column and a struct column holding one are each one
    ``SpiralDBEntry`` column, with their own names; the other columns keep their types."""
    source = _source()
    plain = _source("plain")

    tags, data = source.output_schema()
    plain_tags, plain_data = plain.output_schema()

    assert tags == plain_tags
    assert data["vector"] is SpiralDBEntry
    assert data["embeddings"] is SpiralDBEntry
    assert {k: v for k, v in data.items() if v is not SpiralDBEntry} == dict(plain_data)


def test_other_columns_read_as_from_a_table_without_the_encoded_ones(
    stored: dict[str, Any],
):
    """Every other column, and every record id, equals the plain table's, in the same
    order of rows."""
    rows = _table(_source(), all_info=True)
    plain = _table(_source("plain"), all_info=True)

    for name in ("unit", "time", "rate", "label"):
        assert rows.column(name).equals(plain.column(name)), name
        assert rows.schema.field(name) == plain.schema.field(name), name
    assert _record_ids(rows) == _record_ids(plain)


def test_each_reference_names_its_entry(stored: dict[str, Any]):
    """A reference holds the table id, the pinned version, the row's primary key as
    canonical JSON in key order, and the column."""
    source = _source()
    rows = _table(source)

    # The rows come in key order: the references' keys follow it.
    keys = [
        '{"unit":"u1","time":"2026-01-01T12:00:01.000000Z"}',
        '{"unit":"u1","time":"2026-01-02T00:00:00.000005Z"}',
        '{"unit":"u2","time":"2026-01-01T12:00:00.123456Z"}',
    ]
    for column in ("vector", "embeddings"):
        references = _entries(rows, column)
        assert [r.key for r in references] == keys
        assert {r.table_id for r in references} == {source.table_id}
        assert {r.version for r in references} == {source.pinned_version}
        assert {r.column for r in references} == {column}


@pytest.mark.parametrize("column", ["vector", "embeddings"])
def test_read_returns_the_stored_entry_exactly(stored: dict[str, Any], column: str):
    """``read`` returns one row of the column as stored, its encoding's field
    metadata included; a struct column is returned whole."""
    source = _source()
    rows = _table(source)
    plain_keys = list(
        zip(*(_plain_rows().column(c).to_pylist() for c in ("unit", "time")))
    )

    for entry, unit, time in zip(
        _entries(rows, column), _values(rows, "unit"), _values(rows, "time")
    ):
        read = entry.read()
        assert read.num_rows == 1
        assert read.column_names == [column]
        expected = stored[column][plain_keys.index((unit, time))]
        assert read.column(column)[0] == expected
        if column == "vector":
            assert read.schema.field(column).metadata == _ENCODING
        else:
            assert read.schema.field(column).type.field("model_a").metadata == _ENCODING


def test_the_scan_never_reads_the_encoded_columns(stored: dict[str, Any]):
    """A read scans the other columns only; a table without encoded columns is
    scanned whole, as before."""
    fake_spiral_sdk.scan_log.clear()
    _table(_source())
    _table(_source("plain"))

    encoded_scan, plain_scan = fake_spiral_sdk.scan_log
    assert encoded_scan.columns is not None
    assert "vector" not in encoded_scan.columns
    assert "embeddings" not in encoded_scan.columns
    assert set(encoded_scan.columns) == {"unit", "time", "rate", "label"}
    assert plain_scan.columns is None


def test_sync_and_async_reads_give_the_same_references(stored: dict[str, Any]):
    """``iter_data`` and ``async_iter_data`` give the same references, as objects."""
    source = _source()

    async def collect() -> list[Any]:
        return [pair async for pair in source.async_iter_data()]

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sync = list(source.iter_data())
        asynchronous = asyncio.run(collect())

    for column in ("vector", "embeddings"):
        sync_refs = [data[column] for _, data in sync]
        async_refs = [data[column] for _, data in asynchronous]
        assert sync_refs == async_refs
        assert all(isinstance(r, SpiralDBEntry) for r in sync_refs)


def test_a_function_pod_receives_the_reference_and_reads_it(stored: dict[str, Any]):
    """A function pod over the source gets ``SpiralDBEntry`` objects, can read them,
    and can return one, stored as a reference."""

    @function_pod(output_keys=("norm", "same"))
    def first_norm(vector: SpiralDBEntry) -> tuple[float, SpiralDBEntry]:
        assert isinstance(vector, SpiralDBEntry)
        value = vector.read().column("vector")[0].as_py()
        return value["block_0"]["norms"], vector

    source = _source()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = first_norm.pod(source.select_data_columns(["vector"])).as_table()

    assert sorted(_values(result, "norm")) == [0.125, 1.5, 2.25]
    assert result.schema.field("same").type.extension_name == "orcapod.spiraldb.entry"


def test_a_new_version_moves_every_reference(stored: dict[str, Any]):
    """When ``check_for_new_data`` pins a newer version, every reference names it,
    also for rows whose entry did not change (the price of an exact reference)."""
    source = _source()
    before = _entries(_table(source), "vector")
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        project.table("default.encoded").write(
            pa.table(
                {
                    "unit": pa.array(["u9"], pa.large_string()),
                    "time": pa.array([_TIMES[2]], pa.timestamp("us", tz="UTC")),
                    "rate": pa.array([9.0], pa.float64()),
                    "label": pa.array(["z"], pa.large_string()),
                }
            )
        )
    assert source.check_for_new_data()

    after = _entries(_table(source), "vector")

    assert {e.version for e in after} == {source.pinned_version}
    assert {e.version for e in before}.isdisjoint({e.version for e in after})
    assert {e.key for e in before} <= {e.key for e in after}


def test_an_encoded_column_cannot_be_a_tag(stored: dict[str, Any]):
    """Naming an encoded column as a tag column is refused, naming the column."""
    with pytest.raises(ValueError, match=r"\['vector'\].*Vortex encoding"):
        _source(tag_columns=["unit", "vector"])


def test_a_condition_on_a_reference_column_is_refused(stored: dict[str, Any]):
    """``where`` on a reference column is refused when the source is built."""
    with pytest.raises((TypeError, ValueError)):
        _source(where={"vector": "x"})


def test_another_stored_extension_is_still_refused():
    """A column carrying a stored extension that is not a Vortex encoding is refused as
    before (``InputValidationError``)."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = project.create_table("default.other", key_schema=_key_schema())
        table.write(_plain_rows())
        table.write_encoded(
            "blob",
            pa.array([b"x", b"y", b"z"], pa.binary()),
            pa.field(
                "blob",
                pa.binary(),
                metadata={b"ARROW:extension:name": b"some.other.type"},
            ),
        )
    with pytest.raises(InputValidationError, match="some.other.type"):
        _source("other")


@pytest.mark.filterwarnings("ignore::orcapod.errors.UnrecordedTableSchemaWarning")
def test_references_are_provisional(stored: dict[str, Any]):
    """Reading a source with reference columns warns that their hash is provisional."""
    reset_provisional_warnings()
    with pytest.warns(ProvisionalHashWarning, match="orcapod.spiraldb.entry"):
        source = SpiralDBTableSource(_PROJECT, "encoded", tag_only_columns=True)
        source.output_schema()


def test_read_of_a_missing_key_raises_lookup_error(stored: dict[str, Any]):
    """A reference whose key the version does not hold reads no row: ``LookupError``."""
    source = _source()
    entry = _entries(_table(source), "vector")[0]
    missing = SpiralDBEntry(
        entry.table_id,
        entry.version,
        '{"unit":"u1","time":"2026-01-01T12:00:00.123456Z"}',
        "vector",
    )

    with pytest.raises(LookupError, match="0 rows"):
        missing.read()


@pytest.mark.parametrize(
    "key",
    [
        '{"time":"2026-01-01T12:00:00.123456Z","unit":"u1"}',
        '{"unit":"u1"}',
        '{"unit":"u1","time":"2026-01-01T12:00:00.1234560Z"}',
        '{"unit":1,"time":"2026-01-01T12:00:00.123456Z"}',
    ],
)
def test_read_refuses_a_key_that_does_not_fit_the_primary_key(
    stored: dict[str, Any], key: str
):
    """A key in another order, missing a column, or not in the canonical form of its
    column's type is refused before any scan."""
    source = _source()
    entry = _entries(_table(source), "vector")[0]
    fake_spiral_sdk.scan_log.clear()

    with pytest.raises(ValueError, match="SpiralDB entry"):
        SpiralDBEntry(entry.table_id, entry.version, key, "vector").read()
    assert fake_spiral_sdk.scan_log == []


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_job_stores_references_and_computes_each_once(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """In a job (sync and async), a function pod over the references computes each row
    once, stores the references it returns, and a second run computes nothing."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator

    calls: list[SpiralDBEntry] = []

    @function_pod(output_keys=("norm", "same"))
    def first_norm(vector: SpiralDBEntry) -> tuple[float, SpiralDBEntry]:
        calls.append(vector)
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"], vector

    def run() -> PipelineJob:
        job = PipelineJob(name="refs", database=DeltaTableDatabase(tmp_path / "db"))
        with job:
            first_norm.pod(_source().select_data_columns(["vector"]), label="norm")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            if orchestrator == "async":
                job.run(orchestrator=AsyncPipelineOrchestrator())
            else:
                job.run()
        return job

    job = run()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = job.nodes["norm"].as_table()
    assert len(calls) == 3
    assert sorted(result.column("norm").to_pylist()) == [0.125, 1.5, 2.25]
    same = _entries(result, "same")
    assert sorted(same, key=lambda e: e.key) == sorted(calls, key=lambda e: e.key)

    calls.clear()
    run()
    assert calls == []


def test_another_stored_type_beside_an_encoding_in_a_struct_is_refused():
    """CodeRabbit on PR 680 (spiraldb_entries.py:93): a struct column holding a Vortex
    field and, in another field, a stored type that is not a Vortex encoding is refused
    (``InputValidationError``), as that type is in any other column; it is not hidden
    by the column becoming a reference."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    inner = _encoded_values(3)
    holder = pa.StructArray.from_arrays(
        [inner, pa.array([b"x", b"y", b"z"], pa.binary())],
        fields=[
            pa.field("model_a", _STORAGE, metadata=_ENCODING),
            pa.field(
                "blob",
                pa.binary(),
                metadata={b"ARROW:extension:name": b"some.other.type"},
            ),
        ],
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = project.create_table("default.mixed", key_schema=_key_schema())
        table.write(_plain_rows())
        table.write_encoded("embeddings", holder, pa.field("embeddings", holder.type))

    with pytest.raises(InputValidationError, match="some.other.type"):
        _source("mixed")


def test_a_reference_over_a_date_key_reads_its_entry():
    """CodeRabbit on PR 680 (fake_spiral_sdk.py:783): a reference whose primary key is
    a ``date32`` and a string reads its own entry (the key text's date is turned back
    into the column's date)."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    rows = pa.table(
        {
            "day": pa.array(
                [datetime.date(2026, 1, d) for d in (1, 2, 3)], pa.date32()
            ),
            "unit": pa.array(["u1", "u1", "u2"], pa.large_string()),
            "rate": pa.array([0.5, 1.5, 2.5], pa.float64()),
            "label": pa.array(["a", "b", "c"], pa.large_string()),
        }
    )
    values = _encoded_values(5)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = project.create_table(
            "default.dated",
            key_schema=pa.schema([rows.schema.field("day"), rows.schema.field("unit")]),
        )
        table.write(rows)
        table.write_encoded(
            "vector", values, pa.field("vector", _STORAGE, metadata=_ENCODING)
        )

    entries = _entries(_table(_source("dated")), "vector")

    assert [e.key for e in entries] == [
        '{"day":"2026-01-01","unit":"u1"}',
        '{"day":"2026-01-02","unit":"u1"}',
        '{"day":"2026-01-03","unit":"u2"}',
    ]
    for index, entry in enumerate(entries):
        assert entry.read().column("vector")[0] == values[index]


@pytest.mark.parametrize("limit", [None, 1])
def test_a_projected_scan_filters_on_a_column_it_does_not_return(limit: int | None):
    """CodeRabbit on PR 680 (spiraldb_connector.py:648): ``scan_batches(columns=...)``
    with an equality applied here (a ``float16`` column, which has no SDK literal) on a
    column outside ``columns`` reads that column, filters, and returns only
    ``columns``, as without a projection."""
    from orcapod.databases import SpiralDBConnector
    from orcapod.types import Condition

    rows = pa.table(
        {
            "k": list(range(6)),
            "h": pa.array([1.0, 2.0] * 3, pa.float64()).cast(pa.float16()),
            "s": ["x", "y", "x", "y", "x", "y"],
        }
    )
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        project.create_table("default.half", key_schema=[("k", pa.int64())]).write(rows)
        table = SpiralDBConnector(_PROJECT).lookup_table("half")
        batches = list(
            table.scan_batches(
                where=Condition.of(h=2.0), limit=limit, columns=["k", "s"]
            )
        )

    found = pa.Table.from_batches(batches)
    assert found.column_names == ["k", "s"]
    assert found.column("k").to_pylist() == [1, 3, 5][:limit]
