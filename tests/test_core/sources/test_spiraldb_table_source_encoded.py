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
import os
import warnings
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.core.sources import SpiralDBTableSource
from orcapod.errors import (
    InputValidationError,
    ProvisionalHashWarning,
    SpiralDBEntryMissingError,
)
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
    """CodeRabbit on PR 680 (test line 340): ``where`` on a reference column is refused
    with ``ValueError`` naming it, when the source is built and by ``where()``, before
    the value's type is checked."""
    with pytest.raises(ValueError, match=r"\['vector'\].*entry references"):
        _source(where={"vector": "x"})
    source = _source()
    for value in ("x", 1.5):
        with pytest.raises(ValueError, match=r"\['embeddings', 'vector'\]"):
            source.where(vector=value, embeddings=value, rate=1.5)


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
    """A reference whose key the version does not hold reads no row:
    ``SpiralDBEntryMissingError``, a ``LookupError``."""
    source = _source()
    entry = _entries(_table(source), "vector")[0]
    missing = SpiralDBEntry(
        entry.table_id,
        entry.version,
        '{"unit":"u1","time":"2026-01-01T12:00:00.123456Z"}',
        "vector",
        entry.service,
    )

    with pytest.raises(SpiralDBEntryMissingError, match="holds no row") as raised:
        missing.read()
    assert isinstance(raised.value, LookupError)
    assert raised.value.entry == missing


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
        SpiralDBEntry(
            entry.table_id, entry.version, key, "vector", entry.service
        ).read()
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


# --------------------------------------------------------------------------------------
# The value hash is the entry's content, fetched together (ITL-1789, developer's D54).
# --------------------------------------------------------------------------------------


def _entry_scans() -> list[fake_spiral_sdk.ScanRecord]:
    """The scans that read entries: those with key ranges."""
    return [record for record in fake_spiral_sdk.scan_log if record.key_ranges]


def _write_row(unit: str, time: datetime.datetime) -> None:
    """Upsert one more row into ``encoded``, giving the table a new version."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        project.table("default.encoded").write(
            pa.table(
                {
                    "unit": pa.array([unit], pa.large_string()),
                    "time": pa.array([time], pa.timestamp("us", tz="UTC")),
                    "rate": pa.array([9.0], pa.float64()),
                    "label": pa.array(["z"], pa.large_string()),
                }
            )
        )


def _rewrite_vector(keep: list[bool], values: pa.Array[Any]) -> None:
    """Write a new version of ``encoded``: the rows ``keep`` names, with ``vector``
    replaced by ``values``."""
    fake_spiral_sdk.ExternalProject(_PROJECT).table("default.encoded").rewrite_rows(
        pa.array(keep), "vector", values
    )


def _rewrite_column(keep: list[bool], column: str, values: pa.Array[Any]) -> None:
    """Write a new version of ``encoded``: the rows ``keep`` names, with ``column``
    replaced by ``values``."""
    fake_spiral_sdk.ExternalProject(_PROJECT).table("default.encoded").rewrite_rows(
        pa.array(keep), column, values
    )


def _run(job: Any, orchestrator: str, error_policy: str = "continue") -> Any:
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
    from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if orchestrator == "async":
            return job.run(
                orchestrator=AsyncPipelineOrchestrator(error_policy=error_policy)  # pyright: ignore[reportArgumentType]
            )
        return job.run(
            orchestrator=SyncPipelineOrchestrator(error_policy=error_policy)  # pyright: ignore[reportArgumentType]
        )


def test_equal_content_at_two_versions_hashes_alike(stored: dict[str, Any]):
    """An entry unchanged by a new version keeps its hash; an entry rewritten under
    its key gets another; the reference's fields are in no hash."""
    source = _source()
    before = _entries(_table(source), "vector")
    _write_row("u9", _TIMES[2])
    assert source.check_for_new_data()
    after = _entries(_table(source), "vector")
    by_key = {e.key: e for e in after}

    for entry in before:
        assert by_key[entry.key] != entry
        assert by_key[entry.key].content_hash() == entry.content_hash()
    assert len({e.content_hash() for e in after}) == len(after)

    _rewrite_vector([True] * 4, _encoded_values(5).take([0, 1, 2, 0]))
    assert source.check_for_new_data()
    rewritten = {e.key: e for e in _entries(_table(source), "vector")}
    for entry in before:
        assert rewritten[entry.key].content_hash() != entry.content_hash()
    assert all(
        h.method == "spiraldb_entry_v1" for h in (e.content_hash() for e in after)
    )


def test_reading_and_building_fetch_no_entry(stored: dict[str, Any]):
    """Building the source, reading its rows (sync and async, with source info and
    system tags), ``head`` and the schema make no entry scan: an entry is fetched only
    where a data row is hashed. Asking for the rows' content hashes hashes them: one
    scan for every row."""
    fake_spiral_sdk.scan_log.clear()
    source = _source()

    async def collect() -> list[Any]:
        return [pair async for pair in source.async_iter_data()]

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _ = source.as_table(columns={"source": True, "system_tags": True})
        _ = list(source.iter_data())
        _ = asyncio.run(collect())
        _ = source.head()
        _ = source.output_schema()
        _ = source.content_hash()
        _ = source.pipeline_hash()

    assert _entry_scans() == []

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        hashed = source.as_table(columns={"content_hash": True})
    (scan,) = _entry_scans()
    assert scan.key_ranges == 3
    assert hashed.num_rows == 3


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_job_fetches_its_entries_with_one_scan_per_version(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """A function node over two reference columns fetches every entry of its rows with
    ONE scan (both columns, one key range per row), never one per row; a second run
    fetches nothing; after the pin moves, one more scan, and only the new row is
    computed (the unchanged entries keep their hashes). The source hands its rows on in
    one read batch here (see the next test for several)."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)

    calls: list[str] = []

    @function_pod(output_keys=("norm", "count"))
    def both(vector: SpiralDBEntry, embeddings: SpiralDBEntry) -> tuple[float, int]:
        calls.append(vector.key)
        norm = vector.read().column("vector")[0].as_py()["block_0"]["norms"]
        count = embeddings.read().column("embeddings")[0].as_py()["count"]
        return norm, count

    source = _source()
    job = PipelineJob(name="refs", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        both.pod(source.select_data_columns(["vector", "embeddings"]), label="both")

    fake_spiral_sdk.scan_log.clear()
    _run(job, orchestrator)
    scans = _entry_scans()
    assert len(calls) == 3
    assert len(scans) == 1
    assert scans[0].key_ranges == 3
    assert set(scans[0].columns or ()) == {"unit", "time", "vector", "embeddings"}
    assert scans[0].version == source.pinned_version
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = job.nodes["both"].as_table()
    assert sorted(result.column("count").to_pylist()) == [10, 20, 30]

    calls.clear()
    fake_spiral_sdk.scan_log.clear()
    _run(job, orchestrator)
    assert calls == []
    assert _entry_scans() == []

    # CodeRabbit on PR 680 (test line 722): the new row gets both encoded values, so
    # it computes and stores its result, not only starts.
    _write_row("u9", _TIMES[2])
    # A vector of its own (equal content would reuse a stored result, by design).
    _rewrite_vector(
        [True] * 4,
        pa.concat_arrays([_encoded_values(0), _encoded_values(5).slice(0, 1)]),
    )
    _rewrite_column([True] * 4, "embeddings", stored["embeddings"].take([0, 1, 2, 1]))
    fake_spiral_sdk.scan_log.clear()
    summary = _run(job, orchestrator)
    scans = _entry_scans()
    assert len(scans) == 1
    assert scans[0].key_ranges == 4
    assert calls == ['{"unit":"u9","time":"2026-01-01T12:00:00.123456Z"}']
    assert summary.nodes["both"].failed == 0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = job.nodes["both"].as_table()
    assert sorted(result.column("count").to_pylist()) == [10, 20, 20, 30]


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_async_batches_follow_the_sources_read_batches(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """The sync node fetches all its rows' entries with one scan. The async node takes
    together the rows that have arrived: at most one fetch per read batch its source
    hands on (the fake's batches hold two rows: here two batches for three rows), so
    never one per row."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="batches", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(_source().select_data_columns(["vector"]), label="norm")

    assert fake_spiral_sdk.scan_batch_rows == 2
    fake_spiral_sdk.scan_log.clear()
    _run(job, orchestrator)

    ranges = [s.key_ranges for s in _entry_scans()]
    assert sum(ranges) == 3
    if orchestrator == "sync":
        assert ranges == [3]
    else:
        assert len(ranges) <= 2


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_rows_of_two_versions_take_one_scan_per_version(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """References of two table versions in one input (a source given them, with a
    source id) are fetched with one scan per version: two scans for seven rows."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)

    first = _entries(_table(_source()), "vector")
    _write_row("u9", _TIMES[2])
    _rewrite_vector([True] * 4, _encoded_values(0).take([0, 1, 2, 0]))
    second = _entries(_table(_source()), "vector")
    assert {e.version for e in first} != {e.version for e in second}
    rows: Any = [{"id": i, "vector": e} for i, e in enumerate([*first, *second])]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        refs = DictSource(
            rows, tag_columns=["id"], tag_only_columns=True, source_id="refs"
        )

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="two", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(refs, label="norm")

    fake_spiral_sdk.scan_log.clear()
    _run(job, orchestrator)

    scans = _entry_scans()
    assert sorted(s.version for s in scans) == sorted(
        {first[0].version, second[0].version}
    )
    assert sorted(s.key_ranges for s in scans) == [3, 4]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert job.nodes["norm"].as_table().num_rows == 7


def _source_with_a_missing_entry() -> Any:
    """A source of three references, the second naming a key its version lacks."""
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    missing = SpiralDBEntry(
        entries[0].table_id,
        entries[0].version,
        '{"unit":"u7","time":"2026-01-01T12:00:00.123456Z"}',
        "vector",
        entries[0].service,
    )
    rows: Any = [
        {"id": 0, "vector": entries[0]},
        {"id": 1, "vector": missing},
        {"id": 2, "vector": entries[2]},
    ]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return DictSource(
            rows, tag_columns=["id"], tag_only_columns=True, source_id="refs"
        )


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_missing_entry_fails_its_row_only(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """Under ``continue``, a reference whose entry is missing is one failed row; the
    other rows are computed, still with one scan."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    calls: list[str] = []

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        calls.append(vector.key)
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="miss", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(_source_with_a_missing_entry(), label="norm")

    fake_spiral_sdk.scan_log.clear()
    summary = _run(job, orchestrator)

    assert len(calls) == 2
    assert len(_entry_scans()) == 1
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert job.nodes["norm"].as_table().num_rows == 2
    node = summary.nodes["norm"]
    assert (node.computed, node.failed) == (2, 1)
    assert isinstance(node.first_error, SpiralDBEntryMissingError)


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_missing_entry_stops_a_fail_fast_run(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """Under ``fail_fast``, the missing entry raises ``SpiralDBEntryMissingError``."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="miss", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(_source_with_a_missing_entry(), label="norm")

    with pytest.raises(BaseException) as raised:
        _run(job, orchestrator, error_policy="fail_fast")

    def chain(exc: BaseException) -> list[BaseException]:
        found = [exc]
        for inner in getattr(exc, "exceptions", ()):
            found.extend(chain(inner))
        if exc.__cause__ is not None:
            found.extend(chain(exc.__cause__))
        return found

    assert any(isinstance(e, SpiralDBEntryMissingError) for e in chain(raised.value))


def test_read_after_hashing_fetches_nothing_more(stored: dict[str, Any]):
    """``read`` returns the bytes that were hashed, from the process cache: no scan."""
    entries = _entries(_table(_source()), "vector")
    SpiralDBEntry.prefetch(entries)
    fake_spiral_sdk.scan_log.clear()

    values = [e.read() for e in entries]
    hashes = [e.content_hash() for e in entries]

    assert _entry_scans() == []
    assert [v.column("vector")[0] for v in values] == [
        stored["vector"][i] for i in range(3)
    ]
    assert len(set(hashes)) == 3


def test_read_never_reads_another_version(stored: dict[str, Any]):
    """A reference reads its own version, also after the table changed: a deleted row
    is still read at the version that held it, and a key its version never held is
    missing although a later version holds it."""
    source = _source()
    entries = _entries(_table(source), "vector")
    _rewrite_vector([False, True, True], _encoded_values(9).take([1, 2]))
    _write_row("u7", _TIMES[0])

    assert entries[0].read().column("vector")[0] == stored["vector"][0]
    later = SpiralDBEntry(
        entries[0].table_id,
        entries[0].version,
        '{"unit":"u7","time":"2026-01-01T12:00:01.000000Z"}',
        "vector",
        entries[0].service,
    )
    with pytest.raises(SpiralDBEntryMissingError):
        later.read()
    with pytest.raises(SpiralDBEntryMissingError):
        later.content_hash()


def test_references_record_the_service_and_read_through_it(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """A reference records the address of the service its source read (the source's
    ``server.url``), and ``read`` opens a client of that address unless given one."""
    from orcapod.databases import spiraldb_connector

    address = "https://spiral.example.invalid"
    entries = _entries(_table(_source(overrides={"server.url": address})), "vector")
    assert {e.service for e in entries} == {address}

    asked: list[str] = []
    real = spiraldb_connector.client_for_service

    def recording(service: str) -> Any:
        asked.append(service)
        return real(service)

    monkeypatch.setattr(spiraldb_connector, "client_for_service", recording)
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    monkeypatch.setattr(spiraldb_entries, "client_for_service", recording)
    _ = entries[0].read()
    assert asked == [address]

    given = fake_spiral_sdk.fake_module.Client()
    opened: list[str] = []
    original = given.keyed_table_by_id

    def counting(table_id: str, **kwargs: Any) -> Any:
        opened.append(table_id)
        return original(table_id, **kwargs)

    given.keyed_table_by_id = counting  # pyright: ignore[reportAttributeAccessIssue]
    asked.clear()
    _ = entries[1].read(client=given)
    assert asked == []
    assert opened == [entries[1].table_id]


@pytest.mark.parametrize(
    ("selected", "kwargs"),
    [
        (["rate"], {}),
        (["vector", "rate"], {}),
        (["label", "embeddings", "vector"], {}),
        # CodeRabbit on PR 680 (spiraldb_table_source.py:591): rows named by a column
        # that is not the primary key; a reference still needs the primary key.
        (["vector"], {"tag_columns": ["label"], "record_id_columns": "label"}),
        (
            ["rate", "embeddings"],
            {"tag_columns": ["label"], "record_id_columns": "label"},
        ),
        (["rate"], {"tag_columns": ["label"], "record_id_columns": "label"}),
    ],
)
def test_a_projected_read_places_the_references_as_the_whole_read(
    stored: dict[str, Any], selected: list[str], kwargs: dict[str, Any]
):
    """A read of some data columns (ITL-1776, merged into this PR) scans no encoded
    column, and each reference it keeps is in its place with the whole read's values.
    The primary key is scanned for the references when they are kept, and left out of
    the result when the selection did not ask for it."""
    from orcapod import PipelineJob
    from orcapod.core.streams.arrow_table_stream import pending_whole_read
    from orcapod.databases import InMemoryArrowDatabase

    config = {"source": True, "system_tags": True}
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with job:
            _source(**kwargs).select_data_columns(selected, label="sel")
        node = next(n for n in job.nodes.values() if n.node_type == "source")
        whole = node.execute().as_table(columns=config)
        fake_spiral_sdk.scan_log.clear()
        read = pending_whole_read(node.execute(read_columns=selected))
        assert read is not None
        narrowed = read.projected_table(selected, columns=config)

    assert narrowed is not None
    tags = set(kwargs.get("tag_columns", ["unit", "time"]))
    unread = [
        c
        for c in ("unit", "time", "rate", "label", "vector", "embeddings")
        if c not in selected and c not in tags
    ]
    expected = whole.drop_columns(
        unread + [f"{constants.SOURCE_PREFIX}{c}" for c in unread]
    )
    assert narrowed.schema.equals(expected.schema, check_metadata=True)
    assert narrowed.equals(expected)
    for record in fake_spiral_sdk.scan_log:
        assert record.columns is not None
        assert not {"vector", "embeddings"} & set(record.columns)


# --------------------------------------------------------------------------------------
# Review of 96c8ae4 (CodeRabbit on PR 680): one test per finding.
# --------------------------------------------------------------------------------------


def _store_folder(table_id: str) -> Path:
    """The fake store's folder of one table (its versions are ``v<N>.arrow``)."""
    return Path(os.environ[fake_spiral_sdk._ROOT_ENV]) / table_id  # pyright: ignore[reportPrivateUsage]


def _at_version(entry: SpiralDBEntry, version: int) -> SpiralDBEntry:
    return SpiralDBEntry(
        entry.table_id, version, entry.key, entry.column, entry.service
    )


def test_a_version_the_table_no_longer_holds_is_missing(stored: dict[str, Any]):
    """CodeRabbit (spiraldb_connector.py:552): SpiralDB's ``asof`` is a cutoff. A
    reference to a version that is gone (or never was) is missing, never read from the
    snapshot before it, when read and when hashed."""
    entries = _entries(_table(_source()), "vector")
    pinned = entries[0].version
    _rewrite_vector([True] * 3, _encoded_values(3))  # pinned + 1
    _rewrite_vector([True] * 3, _encoded_values(4))  # pinned + 2
    (_store_folder(entries[0].table_id) / f"v{pinned + 1}.arrow").unlink()

    for gone in (_at_version(entries[0], pinned + 1), _at_version(entries[1], 999)):
        with pytest.raises(SpiralDBEntryMissingError, match="has no version"):
            gone.read()
        with pytest.raises(SpiralDBEntryMissingError, match="has no version"):
            gone.content_hash()
    newest = _at_version(entries[0], pinned + 2)
    assert newest.read().column("vector")[0] == _encoded_values(4)[0]


def test_a_dropped_table_makes_its_group_missing_and_others_fetch(
    stored: dict[str, Any],
):
    """CodeRabbit (spiraldb_entries.py:414): when one table of a prefetch is gone, its
    entries are missing and the other table's entries are still fetched, in the same
    prefetch; nothing more is scanned after."""
    kept = _entries(_table(_source()), "vector")
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        doomed = project.create_table("default.doomed", key_schema=_key_schema())
        doomed.write(_plain_rows())
        doomed.write_encoded(
            "vector",
            _encoded_values(2),
            pa.field("vector", _STORAGE, metadata=_ENCODING),
        )
    gone = _entries(_table(_source("doomed")), "vector")
    project.drop_table("default.doomed")
    fake_spiral_sdk.scan_log.clear()

    SpiralDBEntry.prefetch([*gone, *kept])
    assert len(_entry_scans()) == 1
    fake_spiral_sdk.scan_log.clear()
    assert len({e.content_hash() for e in kept}) == 3
    for entry in gone:
        with pytest.raises(SpiralDBEntryMissingError, match="cannot be opened"):
            entry.content_hash()
    assert _entry_scans() == []


def test_a_cache_cleared_during_a_fetch_does_not_make_an_entry_missing(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:494): the hash comes from what the fetch found,
    not from reading the cache again, so a clear in between changes nothing."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entry = _entries(_table(_source()), "vector")[0]
    real = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]

    def fetch_then_clear(*args: Any, **kwargs: Any) -> Any:
        found = real(*args, **kwargs)
        spiraldb_entries.clear_entry_cache()
        return found

    monkeypatch.setattr(spiraldb_entries, "_fetch", fetch_then_clear)
    spiraldb_entries.clear_entry_cache()
    assert entry.content_hash().method == "spiraldb_entry_v1"


def test_a_read_through_a_given_client_neither_uses_nor_fills_the_cache(
    stored: dict[str, Any],
):
    """CodeRabbit (spiraldb_entries.py:515): a read with ``client`` always asks
    SpiralDB through it, also for an entry held; what it read is not kept for reads
    without a client."""
    entries = _entries(_table(_source()), "vector")
    given = fake_spiral_sdk.fake_module.Client()
    SpiralDBEntry.prefetch(entries[:1])
    fake_spiral_sdk.scan_log.clear()

    assert entries[0].read(client=given).column("vector")[0] == stored["vector"][0]
    _ = entries[1].read(client=given)
    assert len(_entry_scans()) == 2
    fake_spiral_sdk.scan_log.clear()
    _ = entries[1].content_hash()
    assert len(_entry_scans()) == 1


def test_entries_are_held_per_sign_in(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:515, spiraldb_connector.py:513): what one sign-in
    fetched is not given to another, and the client held for a service is not reused
    after the sign-in changed; the same sign-in shares both."""
    from orcapod.databases.spiraldb_connector import client_for_service

    entries = _entries(_table(_source()), "vector")
    service = entries[0].service
    first_client = client_for_service(service)
    SpiralDBEntry.prefetch(entries)
    fake_spiral_sdk.scan_log.clear()
    _ = entries[0].read()
    assert _entry_scans() == []
    assert client_for_service(service) is first_client

    monkeypatch.setenv("SPIRAL_EXAMPLE_OTHER_SIGN_IN", "1")
    assert client_for_service(service) is not first_client
    _ = entries[0].read()
    _ = entries[1].content_hash()
    assert len(_entry_scans()) == 2


def test_hashes_held_are_bounded(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:338): at most ``ENTRY_CACHE_HASHES`` hashes are
    held, least recently used first out; an entry let go is fetched again at its
    version, with the same hash."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    monkeypatch.setattr(spiraldb_entries, "ENTRY_CACHE_HASHES", 2)
    monkeypatch.setattr(spiraldb_entries, "ENTRY_CACHE_BYTES", 0)  # no value held
    entries = _entries(_table(_source()), "vector")
    first = entries[0].content_hash()
    _ = entries[1].content_hash()
    _ = entries[2].content_hash()
    assert len(spiraldb_entries._CACHE.hashes) == 2  # pyright: ignore[reportPrivateUsage]
    fake_spiral_sdk.scan_log.clear()
    assert entries[0].content_hash() == first
    assert len(_entry_scans()) == 1


def test_a_held_value_holds_its_own_buffers_only(stored: dict[str, Any]):
    """CodeRabbit (spiraldb_entries.py:349): a value kept from a scan of many rows is a
    copy of its one row, not a slice that keeps the scan's buffers; its field and bytes
    are the scan's."""
    entries = _entries(_table(_source()), "vector")
    SpiralDBEntry.prefetch(entries)
    for index, entry in enumerate(entries):
        value = entry.read()
        # One row: a few bytes of values and validity, never the scan's buffers.
        assert value.get_total_buffer_size() <= 2 * value.nbytes
        assert value.schema.field("vector").metadata == _ENCODING
        assert value.column("vector")[0] == stored["vector"][index]


def test_references_name_the_version_spiraldb_read(stored: dict[str, Any]):
    """CodeRabbit (spiraldb_table_source.py:593): a source built with an ``asof`` that
    is not itself a version names, in its references, the version SpiralDB resolved
    it to, which reads the same entry later."""
    pinned = _entries(_table(_source()), "vector")[0].version
    source = _source(asof=pinned + 50)
    entries = _entries(_table(source), "vector")
    assert {e.version for e in entries} == {pinned}
    _rewrite_vector([True] * 3, _encoded_values(6))  # pinned + 1, under the asof
    assert entries[0].read().column("vector")[0] == stored["vector"][0]


def test_reading_with_warnings_as_errors(stored: dict[str, Any]):
    """CodeRabbit (spiraldb_connector.py:552): the SDK's keyed-table deprecation on
    opening a version is ignored as for every other open, so ``read`` works with
    warnings turned into errors."""
    entries = _entries(_table(_source()), "vector")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        warnings.filterwarnings("ignore", category=ProvisionalHashWarning)
        assert entries[0].read().column("vector")[0] == stored["vector"][0]


def test_a_missing_entry_error_pickles_with_its_notes(stored: dict[str, Any]):
    """CodeRabbit (errors.py:766): the error round-trips through pickle and copy with
    its type, reference, reason, message and notes."""
    import copy
    import pickle

    entry = _entries(_table(_source()), "vector")[0]
    error = SpiralDBEntryMissingError(entry, "the table at version 1 holds no row")
    error.add_note("in column 'vector'")
    for back in (pickle.loads(pickle.dumps(error)), copy.deepcopy(error)):
        assert type(back) is SpiralDBEntryMissingError
        assert back.entry == entry
        assert back.reason == error.reason
        assert str(back) == str(error)
        assert back.__notes__ == ["in column 'vector'"]


# --------------------------------------------------------------------------------------
# Review of 6f629f3 (CodeRabbit on PR 680): the threads it left open.
# --------------------------------------------------------------------------------------


def test_scan_of_a_gone_version_raises_the_missing_entry_error(stored: dict[str, Any]):
    """CodeRabbit (thread on the ``scan()`` docs): ``scan()`` raises
    ``SpiralDBEntryMissingError`` when the table or the version cannot be opened, as
    documented; for a key its version does not hold, it yields no row."""
    entry = _entries(_table(_source()), "vector")[0]
    with pytest.raises(SpiralDBEntryMissingError, match="has no version"):
        _ = _at_version(entry, 999).scan()
    absent = SpiralDBEntry(
        entry.table_id,
        entry.version,
        '{"unit":"u7","time":"2026-01-01T12:00:01.000000Z"}',
        "vector",
        entry.service,
    )
    assert absent.scan().to_table().num_rows == 0


def test_a_sign_in_change_during_a_fetch_keeps_nothing(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (sign-in isolation): a value fetched while the sign-in changed is not
    kept under the earlier sign-in, for a prefetch, a hash and a read; the client is
    not held for it either."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases import spiraldb_connector

    entries = _entries(_table(_source()), "vector")
    calls = {"n": 0}

    def changing() -> object:
        calls["n"] += 1
        return ("sign-in", calls["n"])  # a new sign-in on every look

    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", changing)
    SpiralDBEntry.prefetch(entries)
    _ = entries[0].content_hash()
    _ = entries[1].read()
    assert len(spiraldb_entries._CACHE.hashes) == 0  # pyright: ignore[reportPrivateUsage]
    assert len(spiraldb_entries._CACHE.values) == 0  # pyright: ignore[reportPrivateUsage]

    spiraldb_connector.clear_service_clients()
    monkeypatch.setattr(spiraldb_connector, "_sign_in_key", changing)
    _ = spiraldb_connector.client_for_service(entries[0].service)
    assert spiraldb_connector._SERVICE_CLIENTS == {}  # pyright: ignore[reportPrivateUsage]


def test_a_later_groups_error_keeps_the_earlier_groups(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (async error policy detail): each group is kept as soon as it is
    fetched, so when a later group's scan raises (a transport error, which
    propagates), the earlier group's entries are not fetched again."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    first = _entries(_table(_source()), "vector")
    later = [_at_version(e, e.version + 1) for e in first]
    _rewrite_vector([True] * 3, _encoded_values(3))
    real = spiraldb_entries.scan_keys
    scans = {"n": 0}

    def second_fails(*args: Any, **kwargs: Any) -> Any:
        scans["n"] += 1
        if scans["n"] == 2:
            raise ConnectionError("transport failed")
        return real(*args, **kwargs)

    monkeypatch.setattr(spiraldb_entries, "scan_keys", second_fails)
    with pytest.raises(ConnectionError):
        SpiralDBEntry.prefetch([*first, *later])
    monkeypatch.setattr(spiraldb_entries, "scan_keys", real)
    fake_spiral_sdk.scan_log.clear()
    assert len({e.content_hash() for e in first}) == 3
    assert _entry_scans() == []


# --------------------------------------------------------------------------------------
# Review of ea10790 (CodeRabbit on PR 680).
# --------------------------------------------------------------------------------------


def test_each_held_value_is_charged_its_overhead(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:406): a held value is charged its buffers plus
    ``ENTRY_VALUE_OVERHEAD``, so a budget of two small values holds two, not all."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    size = entries[0].read().nbytes
    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(
        spiraldb_entries,
        "ENTRY_CACHE_BYTES",
        2 * (size + spiraldb_entries.ENTRY_VALUE_OVERHEAD),
    )
    SpiralDBEntry.prefetch(entries)
    cache = spiraldb_entries._CACHE  # pyright: ignore[reportPrivateUsage]
    assert len(cache.values) == 2
    assert cache.value_bytes == 2 * (size + spiraldb_entries.ENTRY_VALUE_OVERHEAD)


def test_a_prefetch_keeps_no_value_the_cache_does_not_hold(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:533): a prefetch only fills the cache; it does
    not hold every fetched value until all groups are read."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    real = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    returned: list[int] = []

    def recording(*args: Any, **kwargs: Any) -> Any:
        found = real(*args, **kwargs)
        returned.append(len(found))
        return found

    monkeypatch.setattr(spiraldb_entries, "_fetch", recording)
    SpiralDBEntry.prefetch(entries)
    assert returned == [0]
    assert len({e.content_hash() for e in entries}) == 3
