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
import contextlib
import datetime
import os
import warnings
from collections import Counter, defaultdict
from pathlib import Path
from collections.abc import Iterator
from typing import Any, Never, cast

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.channels import ReadableChannel
from orcapod.core.sources import ArrowTableSource, SpiralDBTableSource
from orcapod.errors import (
    InputValidationError,
    ProvisionalHashWarning,
    SpiralDBEntryMissingError,
)
from orcapod.invocation import InvocationContext
from orcapod.logical_types.provisional import reset_provisional_warnings
from orcapod.logical_types.spiraldb_entry_type import (
    LogicalSpiralDBEntry,
    SpiralDBEntry,
    entry_content_hash,
)
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.system_constants import constants
from orcapod.types import ContentHash, PodConfig, col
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


def test_key_membership_selects_references_without_fetching_payloads(stored) -> None:
    """Use key-range pushdown on a table with Vortex columns."""
    fake_spiral_sdk.count_log.clear()
    source = _source(where=col("unit").is_in(["u2", "u1"]), limit=2)
    table = _table(source)

    assert _values(table, "unit") == ["u1", "u1"]
    assert len(_entries(table, "vector")) == 2
    (scan,) = [s for s in fake_spiral_sdk.count_log if s.key_ranges]
    assert len(scan.key_ranges or ()) == 2
    assert scan.columns is not None
    assert {"vector", "embeddings"}.isdisjoint(scan.columns)
    with pytest.raises(ValueError, match="a condition cannot name"):
        _source(where=col("vector").is_in([1]))


@pytest.mark.parametrize("column", ["vector", "embeddings"])
@pytest.mark.parametrize("change", ["missing", "name", "parameters"])
def test_a_schema_record_cannot_hide_or_change_an_encoding(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, column: str, change: str
) -> None:
    """Reject a conflicting schema record even when the storage types agree."""
    from orcapod.databases.spiraldb_keyed.connector import SpiralDBKeyedConnector
    from orcapod.databases.spiraldb_keyed.schema_table import (
        FROM_SERVICE,
        SchemaRow,
        SchemaTable,
    )
    from orcapod.errors import TableSchemaError

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        connector = SpiralDBKeyedConnector(_PROJECT)
        table = connector.lookup_table("encoded")
        reported = table.arrow_schema()
    field = reported.field(column)
    encoded_field = field if column == "vector" else field.type.field("model_a")
    metadata: dict[bytes | str, bytes | str] = {**_ENCODING}
    if change == "missing":
        metadata.clear()
    elif change == "name":
        metadata[b"ARROW:extension:name"] = b"vortex.other"
    else:
        metadata[b"ARROW:extension:metadata"] = b"changed"
    changed = encoded_field.with_metadata(metadata)
    if column == "embeddings":
        changed = field.with_type(pa.struct([changed, field.type.field("count")]))
    recorded = reported.set(reported.get_field_index(column), changed)
    row = SchemaRow(
        table.table_id,
        "encoded",
        tuple(table.key_columns),
        recorded.serialize().to_pybytes(),
        FROM_SERVICE,
        table.version(),
    )

    def lookup(_self: SchemaTable, table_id: str) -> SchemaRow | None:
        return row if table_id == row.table_id else None

    monkeypatch.setattr(SchemaTable, "row", lookup)
    with connector:
        assert sum(b.num_rows for b in table.scan_batches(columns=["rate"])) == 3
        with pytest.raises(
            TableSchemaError, match=rf"Vortex encoding metadata.*{column}"
        ):
            connector.lookup_table("encoded").arrow_schema()
    with pytest.raises(TableSchemaError, match=rf"Vortex encoding metadata.*{column}"):
        _source()
    fragment = Path(__file__).parents[3] / "changelog.d" / "ITL-1789.md"
    assert "when it prepares a snapshot" in " ".join(fragment.read_text().split())


def test_dictionary_wrapped_vortex_columns_report_an_unsupported_layout(
    stored: dict[str, Any],
) -> None:
    """Name the unsupported physical layout before presenting a source schema."""
    from orcapod.errors import TableSchemaError

    values = pa.StructArray.from_arrays(
        [stored["vector"]], fields=[pa.field("encoded", _STORAGE, metadata=_ENCODING)]
    )
    wrapped = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 2], pa.int16()), values, ordered=True
    )
    table = fake_spiral_sdk.ExternalProject(_PROJECT).table("default.encoded")
    table.write_encoded("wrapped", wrapped, pa.field("wrapped", wrapped.type))

    with pytest.raises(TableSchemaError, match=r"'wrapped'.*dictionary-wrapped"):
        _source()
    section = _source_guide().split("#### Columns stored in a Vortex encoding", 1)[1]
    assert "Dictionary-wrapped Vortex encodings raise `TableSchemaError`" in section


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


@pytest.mark.parametrize("mixed", [False, True])
def test_primary_key_column_reference(stored: dict[str, Any], mixed: bool) -> None:
    """Read and hash a key locator alone or in the same scan as a payload locator."""
    original = _entries(_table(_source()), "vector")[0]
    key_ref = SpiralDBEntry(
        original.table_id, original.version, original.key, "unit", original.service
    )
    scanned = key_ref.scan().to_table()
    assert _values(scanned, "unit") == ["u1"]
    if mixed:
        payload = original.scan().to_table()
        fake_spiral_sdk.count_log.clear()
        with SpiralDBEntry.prefetched([original, key_ref]):
            assert original.content_hash() == entry_content_hash(payload)
            assert key_ref.content_hash() == entry_content_hash(scanned)
            assert original.read().equals(payload, check_metadata=True)
            assert key_ref.read().equals(scanned, check_metadata=True)
        (scan,) = _entry_scans()
        assert scan.columns == ["unit", "time", "vector"]
    else:
        assert key_ref.read().equals(scanned, check_metadata=True)
        assert key_ref.content_hash() == entry_content_hash(scanned)


@pytest.mark.parametrize("record_id_columns", [None, ["time"]])
def test_full_source_info_token(
    stored: dict[str, Any], record_id_columns: list[str] | None
) -> None:
    """Include the column and use the source's record ID, even when overridden."""
    source = _source(record_id_columns=record_id_columns)
    table = _table(source, columns={"source": True, "system_tags": True})
    (record_column,) = [
        name for name in table.column_names if name.startswith("_tag_record_id::")
    ]
    record_id = _values(table, record_column)[0]
    for column in ("vector", "embeddings"):
        entry = _entries(table, column)[0]
        assert (record_id == entry.key) is (record_id_columns is None)
        assert _values(table, f"_source_{column}")[0] == (
            f"{source.source_id}::{record_id}::{column}"
        )
    section = _source_guide().split("##### Entry identity and provenance", 1)[1]
    assert "`<source_id>::<record_id>::<column>`" in section.split("#####", 1)[0]


def test_two_reference_columns_share_one_primary_key_encoding(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.core.sources import spiraldb_entries

    original = spiraldb_entries.row_identifiers
    calls: list[tuple[str, ...]] = []

    def record(table, columns):
        calls.append(tuple(columns))
        return original(table, columns)

    monkeypatch.setattr(spiraldb_entries, "row_identifiers", record)
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)
    source = _source(record_id_columns=["time"])
    table = _table(source, columns={"source": True, "system_tags": True})
    record_column = next(
        c for c in table.column_names if c.startswith("_tag_record_id::")
    )
    assert calls == [("unit", "time")]
    for vector, embeddings, record_id in zip(
        _entries(table, "vector"),
        _entries(table, "embeddings"),
        _values(table, record_column),
        strict=True,
    ):
        assert vector.key == embeddings.key
        assert vector.key != record_id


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
    fake_spiral_sdk.count_log.clear()
    fake_spiral_sdk.scan_log.clear()
    _table(_source())
    _table(_source("plain"))

    (encoded_scan,) = fake_spiral_sdk.count_log
    (plain_scan,) = fake_spiral_sdk.scan_log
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
    fake_spiral_sdk.count_log.clear()

    with pytest.raises(ValueError, match="SpiralDB entry"):
        SpiralDBEntry(
            entry.table_id, entry.version, key, "vector", entry.service
        ).read()
    assert fake_spiral_sdk.count_log == []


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
    second = run()
    assert calls == []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        again = second.nodes["norm"].as_table()
    assert sorted(again.column("norm").to_pylist()) == [0.125, 1.5, 2.25]

    # CodeRabbit on 1e627fc (test line 476): each replayed norm stays with its own
    # reference, compared as pairs sorted by the reference's key.
    def pairs(table: Any) -> list[tuple[Any, Any]]:
        return sorted(
            zip(_entries(table, "same"), table.column("norm").to_pylist()),
            key=lambda pair: pair[0].key,
        )

    assert pairs(again) == pairs(result)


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


@pytest.mark.parametrize("key_type", [pa.date32(), pa.date64()])
def test_a_reference_over_a_date_key_reads_its_entry(key_type: pa.DataType):
    """CodeRabbit on PR 680 (fake_spiral_sdk.py:783): a reference whose primary key is
    a ``date32`` or midnight ``date64`` and a string reads its own entry."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    rows = pa.table(
        {
            "day": pa.array([datetime.date(2026, 1, d) for d in (1, 2, 3)], key_type),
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


def test_a_reference_cannot_use_a_subday_date64_key() -> None:
    from orcapod.errors import RowIdentifierError

    rows = pa.table({"day": pa.array([1], pa.int64()).view(pa.date64()), "rate": [0.5]})
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    table = project.create_table(
        "default.subday", key_schema=rows.select(["day"]).schema
    )
    table.write(rows)
    table.write_encoded(
        "vector",
        _encoded_values(0).slice(0, 1),
        pa.field("vector", _STORAGE, metadata=_ENCODING),
    )
    with pytest.raises(RowIdentifierError, match=r"'day'.*sub-day"):
        _ = _table(_source("subday"))


def test_a_reference_matches_the_physical_date64_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orcapod.core.sources import spiraldb_entries

    rows = pa.table({"day": pa.array([0], pa.int64()).view(pa.date64()), "rate": [0.5]})
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    table = project.create_table(
        "default.midnight", key_schema=rows.select(["day"]).schema
    )
    table.write(rows)
    table.write_encoded(
        "vector",
        _encoded_values(0).slice(0, 1),
        pa.field("vector", _STORAGE, metadata=_ENCODING),
    )
    (entry,) = _entries(_table(_source("midnight")), "vector")
    scan = spiraldb_entries.scan_keys

    def mismatched(*args, **kwargs):
        result = scan(*args, **kwargs)
        index = result.schema.get_field_index("day")
        return result.set_column(
            index,
            result.schema.field(index),
            pa.array([1], pa.int64()).view(pa.date64()),
        )

    monkeypatch.setattr(spiraldb_entries, "scan_keys", mismatched)
    with pytest.raises(SpiralDBEntryMissingError):
        _ = entry.read()


@pytest.mark.parametrize("limit", [None, 1])
def test_a_projected_scan_filters_on_a_column_it_does_not_return(limit: int | None):
    """CodeRabbit on PR 680 (spiraldb_connector.py:648): ``scan_batches(columns=...)``
    with an equality applied here (a ``float16`` column, which has no SDK literal) on a
    column outside ``columns`` reads that column, filters, and returns only
    ``columns``, as without a projection."""
    from orcapod.databases import SpiralDBKeyedConnector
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
        table = SpiralDBKeyedConnector(_PROJECT).lookup_table("half")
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
    return [record for record in fake_spiral_sdk.count_log if record.key_ranges]


_ChannelRow = tuple[TagProtocol, DataProtocol]
_ScanGroups = Counter[tuple[int, int]]


def _record_input_drains(
    monkeypatch: pytest.MonkeyPatch,
) -> _ScanGroups:
    """Record one group per reference version in each function input drain."""
    from orcapod.core.nodes import function_node

    groups: _ScanGroups = Counter()
    drain = function_node._with_waiting_rows  # pyright: ignore[reportPrivateUsage]  # Observe actual input drains.

    async def track_drain(
        reader: ReadableChannel[_ChannelRow], first: _ChannelRow
    ) -> list[_ChannelRow]:
        """Count each row once using its vector reference's version."""
        batch = await drain(reader, first)
        versions: Counter[int] = Counter()
        for _, data in batch:
            entry = cast(object, data["vector"])
            assert isinstance(entry, SpiralDBEntry)
            versions[entry.version] += 1
        groups.update(versions.items())
        return batch

    monkeypatch.setattr(function_node, "_with_waiting_rows", track_drain)
    return groups


def _assert_entry_scan_groups(
    scans: list[fake_spiral_sdk.ScanRecord], expected: _ScanGroups
) -> None:
    """Check scan count and ranges per scan for each version, in any order."""
    assert (
        Counter((scan.version, len(scan.key_ranges or ())) for scan in scans)
        == expected
    )


def _assert_input_batch_scans(
    scans: list[fake_spiral_sdk.ScanRecord],
    row_count: int,
    drains: _ScanGroups | None,
) -> None:
    """Check a single version's sync batch or its observed async drains."""
    ranges = [len(scan.key_ranges or ()) for scan in scans]
    if drains is None:
        assert ranges == [row_count]
    else:
        assert sum(ranges) == row_count
        _assert_entry_scan_groups(scans, drains)


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_fetching_fall_through_column_is_prefetched_before_recording(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, orchestrator: str
) -> None:
    """Batch the reads for output hashing when only a fall-through value is a reference."""
    from collections.abc import Sequence

    from orcapod import PipelineJob
    from orcapod.core.nodes import function_node
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.hashing.prefetch import ExtensionLookupProtocol
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.sources import DictSource
    from orcapod.types import DataValue, NodeConfig

    entries = _entries(_table(_source()), "vector")
    source = DictSource(
        [
            {
                "ref": cast(DataValue, cast(object, entry)),
                "site": f"s{i}",
                "x": i,
                "w": i + 10,
            }
            for i, entry in enumerate(entries)
        ],
        tag_columns=["ref", "site"],
        tag_only_columns=(),
        source_id="references",
    )

    @function_pod(output_keys=["y", "v"])
    def scalar(x: int, w: int) -> tuple[int, int]:
        """Return two scalar values and leave the reference to fall through."""
        return x + 1, w + 1

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="referenced_tags", database=database)
    with job:
        scalar.pod(source, label="producer")
    job.set_ephemeral_database(InMemoryArrowDatabase())
    job.apply_node_config(NodeConfig(is_result_ephemeral=True))

    output_keys: list[str] = []
    prefetch = function_node.prefetched_rows

    def observe_prefetch(
        rows: Sequence[DataProtocol],
        type_converter: ExtensionLookupProtocol,
        semantic_hasher: SemanticHasherProtocol,
    ) -> contextlib.AbstractContextManager[None]:
        """Track output batches separately from input batches, then fetch normally."""
        for row in rows:
            if "y" in row:
                entry = cast(object, row["ref"])
                assert isinstance(entry, SpiralDBEntry)
                output_keys.append(entry.key)
        return prefetch(rows, type_converter, semantic_hasher)

    monkeypatch.setattr(function_node, "prefetched_rows", observe_prefetch)
    # With the shared cache disabled, both input and output hashing read the entries.
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    fake_spiral_sdk.count_log.clear()
    _run(job, orchestrator)
    assert Counter(output_keys) == Counter(entry.key for entry in entries)
    sizes = [len(scan.key_ranges or ()) for scan in _entry_scans()]
    assert sum(sizes) == 2 * len(entries)
    if orchestrator == "sync":
        assert sizes == [len(entries), len(entries)]

    node = job.nodes["producer"]
    hashes = {
        tag["site"]: row.content_hash().to_prefixed_digest()
        for tag, row in node.iter_data()
    }
    (path,) = [p for p in database.list_table_paths() if p[-1] == "pdb_v2"]
    records = database.get_all_records(path)
    assert records is not None
    assert len(hashes) == records.num_rows == len(entries)
    assert {
        row["site"]: row[constants.OUTPUT_DATA_HASH_COL] for row in records.to_pylist()
    } == hashes


@pytest.mark.parametrize(
    "batched", [False, True], ids=["single-scan", "batch-prefetch"]
)
def test_entry_scans_use_full_key_point_ranges(
    stored: dict[str, pa.StructArray], batched: bool
) -> None:
    """Scan and prefetch entries whose keys share a prefix but have different times."""
    rows = _table(_source())
    entries = _entries(rows, "vector")[: 2 if batched else 1]
    fake_spiral_sdk.count_log.clear()

    if batched:
        SpiralDBEntry.prefetch(entries)
    else:
        payload = cast(fake_spiral_sdk.FakeScan, entries[0].scan()).to_table()
        assert payload.column("vector")[0] == stored["vector"][0]

    (scan,) = _entry_scans()
    times = rows.column("time").cast(pa.int64())
    time_type = pa.timestamp("us", tz="UTC")
    bounds = [
        fake_spiral_sdk.FakeKeyBound(
            (
                fake_spiral_sdk.literal("u1", pa.string()),
                fake_spiral_sdk.literal(times[i].as_py(), time_type),
            ),
            inclusive=True,
        )
        for i in range(len(entries))
    ]
    assert scan.key_ranges == [fake_spiral_sdk.FakeKeyRange(b, b) for b in bounds]

    if batched:
        for i, entry in enumerate(entries):
            payload = entry.read()
            assert payload.column("vector")[0] == stored["vector"][i]
            assert entry.content_hash() == entry_content_hash(payload)
        assert _entry_scans() == [scan]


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


@pytest.mark.parametrize("read", ["as_table", "head"])
def test_reading_and_building_fetch_no_entry(stored: dict[str, Any], read: str):
    """Building the source, reading its rows (sync and async, with source info and
    system tags), ``head`` and the schema make no entry scan: an entry is fetched only
    where a data row is hashed. An explicit request for row hashes fetches their
    entries."""
    fake_spiral_sdk.count_log.clear()
    source = _source()

    async def collect() -> list[Any]:
        return [pair async for pair in source.async_iter_data()]

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _ = source.as_table(columns={"source": True, "system_tags": True})
        _ = list(source.iter_data())
        _ = asyncio.run(collect())
        _ = source.head()
        _ = source._repr_html_()  # pyright: ignore[reportPrivateUsage]  # notebook preview
        _ = source.output_schema()
        _ = source.content_hash()
        _ = source.pipeline_hash()

    assert _entry_scans() == []

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        columns = {"content_hash": True}
        hashed = (
            source.head(columns=columns).table
            if read == "head"
            else source.as_table(columns=columns)
        )
    (scan,) = _entry_scans()
    assert len(scan.key_ranges or ()) == 3
    assert hashed.num_rows == 3


@pytest.mark.parametrize("held", [False, True], ids=["source", "held"])
@pytest.mark.parametrize("sort", [False, True], ids=["unsorted", "sorted"])
@pytest.mark.parametrize("n", [0, 1])
def test_head_entry_fetch_boundary(
    stored: dict[str, Any], held: bool, sort: bool, n: int
) -> None:
    """On a cold cache, only the visible rows can cause a payload scan."""
    from orcapod.core.streams import ArrowTableStream

    source = _source(tag_columns=["rate"])
    target: ArrowTableStream | SpiralDBTableSource = source
    if held:
        # Reverse the backing order so the sorted and unsorted heads choose different keys.
        rows = _table(source, columns={"source": True, "system_tags": True})
        target = ArrowTableStream._from_derived_table(
            rows.take(pa.array([2, 1, 0])), tag_columns=["rate"]
        )
    columns: dict[str, Any] = {"sort_by_tags": sort}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fake_spiral_sdk.count_log.clear()
        shown = target.head(n, columns=columns).table
        assert _entry_scans() == []
        columns["content_hash"] = "digest"
        hashed = target.head(n, columns=columns, all_info=sort).table
    assert hashed.num_rows == n
    assert hashed.drop_columns(
        [c for c in hashed.column_names if c not in shown.column_names]
    ).equals(shown)
    if n:
        (scan,) = _entry_scans()
        assert scan.key_ranges is not None
        (bounds,) = scan.key_ranges
        entry = _entries(shown, "vector")[0]
        assert scan.version == entry.version
        assert scan.columns == ["unit", "time", "embeddings", "vector"]
        assert bounds.start is not None
        assert [v.value for v in bounds.start.values] == [
            shown.column("unit")[0].as_py(),
            shown.column("time").cast(pa.int64())[0].as_py(),
        ]
    else:
        assert _entry_scans() == []
    assert "explicit row-hash request" in (SpiralDBEntry.__doc__ or "")


def _record_head_entry_reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record payload fetches independently of the process and row hash caches."""
    from orcapod.core.datagrams import Data
    from orcapod.core.sources import spiraldb_entries

    keys: list[str] = []
    fetch = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    content_hash = Data.content_hash

    def record(entries, *args, **kwargs):
        entries = list(entries)
        keys.extend(entry.key for entry in entries)
        return fetch(entries, *args, **kwargs)

    def hash_uncached(data: Data, hasher=None) -> ContentHash:
        data._invalidate_content_hash_cache()  # pyright: ignore[reportPrivateUsage]
        return content_hash(data, hasher)

    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    monkeypatch.setattr(spiraldb_entries, "_fetch", record)
    monkeypatch.setattr(Data, "content_hash", hash_uncached)
    return keys


@pytest.mark.parametrize("n", [0, 1])
@pytest.mark.parametrize("complete", [False, True], ids=["partial", "complete"])
def test_a_computed_function_head_only_fetches_shown_entries(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, n: int, complete: bool
) -> None:
    @function_pod(output_keys="entry")
    def copy_ref(vector: SpiralDBEntry) -> SpiralDBEntry:
        return vector

    stream = copy_ref.pod(_source(tag_columns=["rate"]).select_data_columns(["vector"]))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if complete:
            assert stream.as_table().num_rows == 3
        else:
            rows = stream.iter_data()
            _ = next(rows)
            _ = next(rows)
        keys = _record_head_entry_reads(monkeypatch)
        shown = stream.head(n, all_info=True).table
    assert shown.num_rows == n
    assert keys == [entry.key for entry in _entries(shown, "entry")]


@pytest.mark.parametrize("n", [0, 1])
@pytest.mark.parametrize("sort", [False, True], ids=["unsorted", "sorted"])
@pytest.mark.parametrize("kind", ["function", "side_effect"])
def test_a_job_node_head_only_fetches_shown_entries(
    stored: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    n: int,
    sort: bool,
    kind: str,
) -> None:
    from orcapod import PipelineJob
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.side_effects import SideEffectPod

    @function_pod(output_keys="vector")
    def copy_ref(vector: SpiralDBEntry) -> SpiralDBEntry:
        return vector

    def receive(vector: SpiralDBEntry, ctx: InvocationContext) -> None:
        delivered.append(vector.key)

    delivered: list[str] = []
    source = _source(tag_columns=["rate"]).select_data_columns(["vector"])
    job = PipelineJob(name="head", database=InMemoryArrowDatabase())
    with job:
        if kind == "function":
            copy_ref.pod(source, label="target")
        else:
            SideEffectPod(receive).process(source, label="target")
    _run(job, "sync")
    expected_deliveries = delivered.copy()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        keys = _record_head_entry_reads(monkeypatch)
        node = job.nodes["target"]
        _ = node.head(n)
        assert keys == []
        shown = node.head(n, columns={"content_hash": True, "sort_by_tags": sort}).table
    assert shown.num_rows == n
    assert keys == [entry.key for entry in _entries(shown, "vector")]
    assert delivered == expected_deliveries


@pytest.mark.parametrize("n", [2, 3])
@pytest.mark.parametrize("nested", [False, True], ids=["one_filter", "nested"])
def test_a_filter_head_hashes_only_matching_entries(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, n: int, nested: bool
) -> None:
    source = _source(tag_columns=["rate"])
    upstream = source.filter(col("rate") >= 0.5) if nested else source
    filtered = upstream.filter(col("rate") >= 1.5)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        keys = _record_head_entry_reads(monkeypatch)
        fake_spiral_sdk.count_log.clear()
        shown = filtered.head(n, all_info=True).table
        assert shown.num_rows == n - 1
        assert sorted(keys) == sorted(
            entry.key
            for column in ("embeddings", "vector")
            for entry in _entries(shown, column)
        )
        (scan,) = _entry_scans()
        assert len(scan.key_ranges or ()) == n - 1
        expected = source.head(n, all_info=True).table.slice(1)
    assert shown.equals(expected, check_metadata=True)


def test_filter_head_defers_hashes_through_a_side_effect_job_node(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod import PipelineJob
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.side_effects import SideEffectJobNode, SideEffectPod

    delivered: list[str] = []

    def receive(vector: SpiralDBEntry, ctx: InvocationContext) -> None:
        delivered.append(vector.key)

    source = _source(tag_columns=["rate"]).select_data_columns(["vector"])
    job = PipelineJob(name="head", database=InMemoryArrowDatabase())
    with job:
        SideEffectPod(receive).process(source, label="target")
    _run(job, "sync")
    node = job.nodes["target"]
    assert isinstance(node, SideEffectJobNode)
    filtered = node.filter(col("rate") >= 1.5)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        keys = _record_head_entry_reads(monkeypatch)
        shown = filtered.head(2, all_info=True).table
    assert shown.num_rows == 1
    assert keys == [entry.key for entry in _entries(shown, "vector")]
    assert len(delivered) == 3


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_job_fetches_both_reference_columns_together(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Batch both reference columns in one scan per input group.

    A rerun scans nothing until the pin moves, then batches all keys again.
    """
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)
    drains = _record_input_drains(monkeypatch)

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

    fake_spiral_sdk.count_log.clear()
    _run(job, orchestrator)
    scans = _entry_scans()
    assert len(calls) == 3
    _assert_input_batch_scans(scans, 3, drains if orchestrator == "async" else None)
    for scan in scans:
        assert set(scan.columns or ()) == {"unit", "time", "vector", "embeddings"}
        assert scan.version == source.pinned_version
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = job.nodes["both"].as_table()
    assert sorted(result.column("count").to_pylist()) == [10, 20, 30]

    calls.clear()
    fake_spiral_sdk.count_log.clear()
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
    fake_spiral_sdk.count_log.clear()
    drains.clear()
    summary = _run(job, orchestrator)
    scans = _entry_scans()
    _assert_input_batch_scans(scans, 4, drains if orchestrator == "async" else None)
    for scan in scans:
        assert set(scan.columns or ()) == {"unit", "time", "vector", "embeddings"}
        assert scan.version == source.pinned_version
    assert calls == ['{"unit":"u9","time":"2026-01-01T12:00:00.123456Z"}']
    assert summary.nodes["both"].failed == 0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = job.nodes["both"].as_table()
    assert sorted(result.column("count").to_pylist()) == [10, 20, 20, 30]


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_entry_batches_follow_the_function_nodes_drains(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Fetch the sync inputs together and the async inputs once per drain."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    drains = _record_input_drains(monkeypatch)

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="batches", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(_source().select_data_columns(["vector"]), label="norm")

    assert fake_spiral_sdk.scan_batch_rows == 2
    fake_spiral_sdk.count_log.clear()
    _run(job, orchestrator)

    _assert_input_batch_scans(
        _entry_scans(), 3, drains if orchestrator == "async" else None
    )


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_rows_of_two_versions_are_fetched_separately(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Fetch all seven references in one scan per version in each input group."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)
    drains = _record_input_drains(monkeypatch)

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

    fake_spiral_sdk.count_log.clear()
    _run(job, orchestrator)

    scans = _entry_scans()
    coverage: Counter[int] = Counter()
    for scan in scans:
        coverage[scan.version] += len(scan.key_ranges or ())
    assert coverage == {first[0].version: 3, second[0].version: 4}
    _assert_entry_scan_groups(
        scans,
        Counter([(first[0].version, 3), (second[0].version, 4)])
        if orchestrator == "sync"
        else drains,
    )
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
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Batch the fetch even when a missing entry fails one row under ``continue``."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    drains = _record_input_drains(monkeypatch)
    calls: list[str] = []

    @function_pod(output_keys=("norm",))
    def norm(vector: SpiralDBEntry) -> float:
        calls.append(vector.key)
        return vector.read().column("vector")[0].as_py()["block_0"]["norms"]

    job = PipelineJob(name="miss", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        norm.pod(_source_with_a_missing_entry(), label="norm")

    fake_spiral_sdk.count_log.clear()
    summary = _run(job, orchestrator)

    assert len(calls) == 2
    _assert_input_batch_scans(
        _entry_scans(), 3, drains if orchestrator == "async" else None
    )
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
    fake_spiral_sdk.count_log.clear()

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
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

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
        fake_spiral_sdk.count_log.clear()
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
    assert fake_spiral_sdk.count_log
    for record in fake_spiral_sdk.count_log:
        assert record.columns is not None
        assert {"vector", "embeddings"}.isdisjoint(record.columns)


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
    fake_spiral_sdk.count_log.clear()

    SpiralDBEntry.prefetch([*gone, *kept])
    assert len(_entry_scans()) == 1
    fake_spiral_sdk.count_log.clear()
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
    fake_spiral_sdk.count_log.clear()

    assert entries[0].read(client=given).column("vector")[0] == stored["vector"][0]
    _ = entries[1].read(client=given)
    assert len(_entry_scans()) == 2
    fake_spiral_sdk.count_log.clear()
    _ = entries[1].content_hash()
    assert len(_entry_scans()) == 1


def test_entries_are_held_per_sign_in(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:515, spiraldb_connector.py:513): what one sign-in
    fetched is not given to another, and the client held for a service is not reused
    after the sign-in changed; the same sign-in shares both."""
    from orcapod.databases.spiraldb_keyed.connector import client_for_service

    entries = _entries(_table(_source()), "vector")
    service = entries[0].service
    first_client = client_for_service(service)
    SpiralDBEntry.prefetch(entries)
    fake_spiral_sdk.count_log.clear()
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
    fake_spiral_sdk.count_log.clear()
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
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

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
    fetched, so when a later group's scan raises (a transport error), the earlier
    group's entries are not fetched again. The error is left to the later entries'
    own hashes (review S3 of fd64224: never raised by the prefetch itself)."""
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
    SpiralDBEntry.prefetch([*first, *later])
    assert scans["n"] == 2
    monkeypatch.setattr(spiraldb_entries, "scan_keys", real)
    fake_spiral_sdk.count_log.clear()
    assert len({e.content_hash() for e in first}) == 3
    assert _entry_scans() == []


# --------------------------------------------------------------------------------------
# Review of ea10790 (CodeRabbit on PR 680).
# --------------------------------------------------------------------------------------


def test_each_held_value_is_charged_its_overhead(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit (spiraldb_entries.py:406): a held value is charged its bytes, its
    key's text and ``ENTRY_VALUE_OVERHEAD``, so a budget of two small values holds
    two, not all."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

    entries = _entries(_table(_source()), "vector")
    sign_in = spiraldb_connector.sign_in_scope()
    charges = [
        spiraldb_entries._charge(  # pyright: ignore[reportPrivateUsage]
            spiraldb_entries._freeze(e.read()),  # pyright: ignore[reportPrivateUsage]
            spiraldb_entries._entry_key(e, sign_in),  # pyright: ignore[reportPrivateUsage]
        )
        for e in entries
    ]
    assert all(c > spiraldb_entries.ENTRY_VALUE_OVERHEAD for c in charges)
    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "ENTRY_CACHE_BYTES", max(charges) * 2)
    SpiralDBEntry.prefetch(entries)
    cache = spiraldb_entries._CACHE  # pyright: ignore[reportPrivateUsage]
    assert len(cache.values) == 2
    assert cache.value_bytes == sum(size for _, size in cache.values.values())
    assert cache.value_bytes <= max(charges) * 2


def test_a_batch_keeps_outcomes_not_values(stored: dict[str, Any]):
    """CodeRabbit (spiraldb_entries.py:533): a batch keeps each entry's content hash,
    never its fetched value, while its rows are hashed."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    with SpiralDBEntry.prefetched(entries):
        batch = spiraldb_entries._BATCH.get()  # pyright: ignore[reportPrivateUsage]
        assert batch is not None
        assert set(batch.outcomes) == set(entries)
        assert all(isinstance(v, ContentHash) for v in batch.outcomes.values())
    assert spiraldb_entries._BATCH.get() is None  # pyright: ignore[reportPrivateUsage]
    assert len({e.content_hash() for e in entries}) == 3


# --------------------------------------------------------------------------------------
# Independent review of fd64224 (PR 680).
# --------------------------------------------------------------------------------------


def _elsewhere(entry: SpiralDBEntry, service: str) -> SpiralDBEntry:
    """``entry`` with another service address."""
    return SpiralDBEntry(
        entry.table_id, entry.version, entry.key, entry.column, service
    )


def _error_chain(exc: BaseException) -> list[BaseException]:
    """``exc``, its causes and the members of an exception group, depth first."""
    found = [exc]
    for inner in getattr(exc, "exceptions", ()):
        found.extend(_error_chain(inner))
    if exc.__cause__ is not None:
        found.extend(_error_chain(exc.__cause__))
    return found


@pytest.mark.parametrize(
    "service", ["https://elsewhere.invalid", "http://api.fake.invalid"]
)
def test_a_service_this_process_never_reached_is_refused_before_signing_in(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, service: str
):
    """Review B1 of fd64224: a reference's address is data. ``read``, ``scan``, a hash
    and a batch of hashes sign in only to an address this process reached through a
    connector or source it built; any other is refused before a client is made or a
    credential taken, telling to pass a client. A given client still reads it."""
    from orcapod.errors import SpiralDBUntrustedServiceError

    entries = _entries(_table(_source()), "vector")
    others = [_elsewhere(e, service) for e in entries[:2]]
    made: list[str | None] = []

    class Recording(fake_spiral_sdk.FakeClient):
        def __init__(self, **kwargs: Any) -> None:
            made.append(kwargs.get("api_url"))
            super().__init__(**kwargs)

    monkeypatch.setattr(fake_spiral_sdk.fake_module, "Client", Recording)
    monkeypatch.setenv("SPIRAL_TOKEN", "synthetic-token")
    for attempt in (
        lambda: others[0].read(),
        lambda: others[0].scan(),
        lambda: others[1].content_hash(),
    ):
        with pytest.raises(SpiralDBUntrustedServiceError, match=r"client=") as raised:
            attempt()
        assert raised.value.service == service
    with SpiralDBEntry.prefetched(others):
        for other in others:
            with pytest.raises(SpiralDBUntrustedServiceError):
                other.content_hash()
    assert made == []

    given = fake_spiral_sdk.FakeClient()
    assert others[0].read(client=given).equals(entries[0].read(client=given))
    assert "Accept references only from producers you trust" in _source_guide()


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_job_over_references_to_an_untrusted_service_raises_at_its_row(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """Review B1 of fd64224: in a job, hashing such a reference raises the refusal
    with its column named, as any error of the row hash; nothing is computed."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.errors import SpiralDBUntrustedServiceError
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    rows: Any = [
        {"id": i, "vector": _elsewhere(e, "https://elsewhere.invalid"), "n": i}
        for i, e in enumerate(entries)
    ]
    source = DictSource(rows, tag_columns=["id"], tag_only_columns=True, source_id="x")
    calls: list[int] = []

    @function_pod(output_keys=("m",))
    def count(vector: SpiralDBEntry, n: int) -> int:
        calls.append(n)
        return n

    job = PipelineJob(name="far", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        count.pod(source, label="count")
    with pytest.raises(BaseException) as raised:
        _run(job, orchestrator)
    chain = _error_chain(raised.value)
    assert any(isinstance(e, SpiralDBUntrustedServiceError) for e in chain)
    assert any("Failed to process column 'vector'" in str(e) for e in chain)
    assert calls == []


def test_an_address_is_trusted_in_any_spelling_and_one_client_is_held_per_address(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """Review B1 and S1 of fd64224: a trusted address is matched normalized (case of
    scheme and host, the default port, a trailing slash), and the clients held for
    references are one per trusted address, whatever sign-ins came and went."""
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

    entries = _entries(_table(_source()), "vector")
    spellings = [
        "HTTPS://API.FAKE.INVALID/",
        "https://api.fake.invalid:443",
        "https://Api.Fake.Invalid",
    ]
    for spelling in spellings:
        import orcapod.core.sources.spiraldb_entries as spiraldb_entries

        spiraldb_entries.clear_entry_cache()
        assert _elsewhere(entries[0], spelling).read().equals(entries[0].read())
    for token in ("one", "two", "three"):
        monkeypatch.setenv("SPIRAL_TOKEN", token)
        _ = spiraldb_connector.client_for_service(spellings[0])
        _ = spiraldb_connector.client_for_service(entries[0].service)
    held = spiraldb_connector._SERVICE_CLIENTS  # pyright: ignore[reportPrivateUsage]
    assert list(held) == ["https://api.fake.invalid"]


@pytest.mark.parametrize("sign_in_known", [True, False])
def test_a_reference_client_is_made_for_the_address_the_trust_check_matched(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch, sign_in_known: bool
):
    """CodeRabbit on 1e627fc (spiraldb_connector.py:536): the client of a reference's
    service is made for the normalized address the trust check matched, never for
    the reference's own spelling, with and without a sign-in that can be told."""
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

    _ = stored
    _ = _source()  # reaches the service: its address is trusted
    real = spiraldb_connector._client_for  # pyright: ignore[reportPrivateUsage]
    asked: list[str | None] = []

    def recording(overrides: Any) -> Any:
        asked.append(dict(overrides or {}).get("server.url"))
        return real(overrides)

    monkeypatch.setattr(spiraldb_connector, "_client_for", recording)
    if not sign_in_known:
        monkeypatch.setattr(spiraldb_connector, "_sign_in_key", lambda: None)
    spiraldb_connector._SERVICE_CLIENTS.clear()  # pyright: ignore[reportPrivateUsage]
    _ = spiraldb_connector.client_for_service("HTTPS://API.FAKE.INVALID:443/")
    assert asked == ["https://api.fake.invalid"]


def _write_into(value: pa.Table) -> int:
    """Write zeros into every buffer of ``value`` that accepts writes; return how many
    accepted."""
    written = 0
    for chunk in value.column(0).chunks:
        pending: list[pa.Array[Any]] = [chunk]
        while pending:
            array = pending.pop()
            for buffer in array.buffers():
                if buffer is not None and buffer.is_mutable and buffer.size:
                    memoryview(buffer).cast("B")[:] = bytes(buffer.size)
                    written += 1
            if isinstance(array, pa.StructArray):
                pending.extend(array.field(i) for i in range(array.type.num_fields))
            elif isinstance(array, (pa.ListArray, pa.LargeListArray)):
                pending.append(array.values)
    return written


def test_what_read_returns_cannot_change_what_is_held(stored: dict[str, Any]):
    """Review B3 of fd64224: ``read`` hands out the caller's own table. Writing into
    every writable buffer of what a first (fetching) read and a later (cached) read
    returned changes neither the next read nor the hash, on several entries."""
    entries = _entries(_table(_source()), "vector")[:2]
    given = fake_spiral_sdk.FakeClient()
    originals = [e.read(client=given) for e in entries]
    hashes = [e.content_hash() for e in entries]  # fetches and holds the values
    for entry, original, hashed in zip(entries, originals, hashes):
        _ = _write_into(entry.read())
        again = entry.read()
        assert all(not b.is_mutable for b in again.column(0).chunks[0].buffers() if b)
        assert again.equals(original)
        assert entry_content_hash(again) == hashed == entry.content_hash()


def test_a_cold_read_returns_a_table_the_cache_does_not_share(stored: dict[str, Any]):
    """Review B3 of fd64224: the first read fetches; writing into what it returned
    changes nothing held."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")[:2]
    given = fake_spiral_sdk.FakeClient()
    originals = [e.read(client=given) for e in entries]
    spiraldb_entries.clear_entry_cache()
    for entry in entries:
        assert _write_into(entry.read()) > 0
    fake_spiral_sdk.count_log.clear()
    for entry, original in zip(entries, originals):
        assert entry.read().equals(original)
        assert entry_content_hash(original) == entry.content_hash()
    assert _entry_scans() == []


def _count_job(tmp_path: Path, source: Any) -> Any:
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("n",))
    def size(vector: SpiralDBEntry, rate: float | None) -> int:
        return len(vector.key) + int(rate or 0)

    job = PipelineJob(name="count", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        size.pod(source.select_data_columns(["vector", "rate"]), label="size")
    return job


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
@pytest.mark.parametrize("condition", ["one_hash_held", "unknown_sign_in"])
def test_a_batch_fetches_each_entry_once_whatever_the_cache_keeps(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    condition: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Fetch each input group once even when the process cache retains few hashes."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 100)
    drains = _record_input_drains(monkeypatch)
    if condition == "one_hash_held":
        monkeypatch.setattr(spiraldb_entries, "ENTRY_CACHE_HASHES", 1)
    else:
        monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    job = _count_job(tmp_path, _source())
    fake_spiral_sdk.count_log.clear()
    summary = _run(job, orchestrator)
    assert summary.nodes["size"].failed == 0
    _assert_input_batch_scans(
        _entry_scans(), 3, drains if orchestrator == "async" else None
    )


@pytest.mark.parametrize("mode", ["sync", "async", "async-split"])
def test_references_a_function_returns_are_fetched_together(
    stored: dict[str, Any],
    tmp_path: Path,
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch output reference reads by version within each recorder drain."""
    from orcapod import PipelineJob
    from orcapod.core.nodes import function_node
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    later = [_at_version(e, e.version + 1) for e in entries]
    _rewrite_vector([True] * 3, _encoded_values(3))
    counts = [3, 5, 1, 4, 0, 2]
    rows: Any = [
        {"id": i, "pick": i % 2, "slot": i // 2, "count": c}
        for i, c in enumerate(counts)
    ]
    plain = DictSource(rows, tag_columns=["id"], tag_only_columns=True)

    drains: list[list[int]] = []
    drain = function_node._with_waiting_rows  # pyright: ignore[reportPrivateUsage]  # Control and observe recorder drains.
    split_sizes = iter((4, 2))

    async def track_drain(
        reader: ReadableChannel[_ChannelRow], first: _ChannelRow
    ) -> list[_ChannelRow]:
        """Observe the real drain or provide two deterministic groups of arrivals."""
        if mode == "async-split":
            batch = [
                first,
                *[await reader.receive() for _ in range(next(split_sizes) - 1)],
            ]
        else:
            batch = await drain(reader, first)
        drains.append([cast(int, data["count"]) for _, data in batch])
        return batch

    monkeypatch.setattr(function_node, "_with_waiting_rows", track_drain)
    orchestrator = "sync" if mode == "sync" else "async"

    @function_pod(output_keys=("ref", "count"))
    def pick(pick: int, slot: int, count: int) -> tuple[SpiralDBEntry, int]:
        return (entries if pick else later)[slot], count

    job = PipelineJob(name="out", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        pick.pod(plain, label="pick")
    fake_spiral_sdk.count_log.clear()
    summary = _run(job, orchestrator)
    assert summary.nodes["pick"].failed == 0
    scans = _entry_scans()
    first_version, later_version = entries[0].version, later[0].version
    assert {scan.version for scan in scans} == {first_version, later_version}
    if mode == "sync":
        assert sorted(len(scan.key_ranges or ()) for scan in scans) == [3, 3]
        drains = [counts]
    elif mode == "async-split":
        assert [len(batch) for batch in drains] == [4, 2]

    keys = _plain_rows()
    units = cast(list[str], _values(keys, "unit"))
    times = cast(list[int], keys.column("time").cast(pa.int64()).to_pylist())
    expected_keys = {
        count: (
            first_version if i % 2 else later_version,
            (units[i // 2], times[i // 2]),
        )
        for i, count in enumerate(counts)
    }
    expected_scans: Counter[tuple[int, tuple[tuple[str, int], ...]]] = Counter()
    for batch in drains:
        keys_by_version: defaultdict[int, list[tuple[str, int]]] = defaultdict(list)
        for count in batch:
            version, key = expected_keys[count]
            keys_by_version[version].append(key)
        expected_scans.update(
            (version, tuple(sorted(batch_keys)))
            for version, batch_keys in keys_by_version.items()
        )

    actual_scans: Counter[tuple[int, tuple[tuple[str, int], ...]]] = Counter()
    for scan in scans:
        scanned_keys: list[tuple[str, int]] = []
        for bounds in scan.key_ranges or ():
            assert bounds.start is not None and bounds.start == bounds.end
            assert bounds.start.inclusive
            unit, time = bounds.start.values
            scanned_keys.append((cast(str, unit.value), cast(int, time.value)))
        actual_scans[scan.version, tuple(sorted(scanned_keys))] += 1
    assert actual_scans == expected_scans
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = job.nodes["pick"].as_table()
    arrival_order = [count for batch in drains for count in batch]
    assert sorted(arrival_order) == sorted(counts)
    assert _values(table, "count") == arrival_order
    fake_spiral_sdk.count_log.clear()
    monkeypatch.setattr(function_node, "_with_waiting_rows", drain)
    _run(job, orchestrator)
    assert _entry_scans() == []


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
@pytest.mark.parametrize("error_policy", ["continue", "fail_fast"])
def test_a_returned_reference_to_a_missing_entry_fails_its_row(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str, error_policy: str
):
    """Review B5 of fd64224: a returned reference whose entry is missing fails its
    row because its result cannot be hashed into the record. Under ``continue``,
    all other rows are recorded. Under ``fail_fast``, sync records the prefix;
    async raises the same error and may retain any subset of successful rows."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    missing = SpiralDBEntry(
        entries[0].table_id,
        entries[0].version,
        '{"unit":"u7","time":"2026-01-01T12:00:00.123456Z"}',
        "vector",
        entries[0].service,
    )
    returned = [entries[0], entries[2], missing, entries[1]]
    rows: Any = [{"id": i, "slot": i, "count": 10 * i} for i in range(4)]
    plain = DictSource(rows, tag_columns=["id"], tag_only_columns=True)

    @function_pod(output_keys=("ref", "count"))
    def pick(slot: int, count: int) -> tuple[SpiralDBEntry, int]:
        return returned[slot], count

    job = PipelineJob(name="out", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        pick.pod(plain, label="pick")
    if error_policy == "fail_fast":
        with pytest.raises(BaseException) as raised:
            _run(job, orchestrator, error_policy)
        assert any(
            isinstance(e, SpiralDBEntryMissingError) for e in _error_chain(raised.value)
        )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            job.run(load_only=True)
            table = job.nodes["pick"].as_table()
        stored_ids = _values(table, "id")
        if orchestrator == "sync":
            assert sorted(stored_ids) == [0, 1]
        else:
            # Async records results in arrival order until the missing entry raises.
            # Successful rows on either side of the failure may have reached it.
            assert len(set(stored_ids)) == len(stored_ids)
            assert set(stored_ids) <= {0, 1, 3}
        assert _values(table, "count") == [10 * i for i in stored_ids]
        assert _entries(table, "ref") == [returned[i] for i in stored_ids]
        return
    summary = _run(job, orchestrator, error_policy)
    assert summary.nodes["pick"].failed == 1
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = job.nodes["pick"].as_table()
    stored_ids = _values(table, "id")
    assert sorted(stored_ids) == [0, 1, 3]
    assert _values(table, "count") == [10 * i for i in stored_ids]
    assert _entries(table, "ref") == [returned[i] for i in stored_ids]
    if orchestrator == "sync":
        assert table.column("count").to_pylist() == [0, 10, 30]


def test_held_values_and_hashes_are_charged_their_variable_size(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """Review S1 of fd64224: a held value is charged its field metadata (it is held
    as IPC bytes with its schema), and a held hash its key's text and missing
    reason, so the budgets bound them."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

    field = pa.field("value", pa.int64(), metadata={b"note": b"x" * 1024 * 1024})
    value = pa.Table.from_arrays([pa.array([1])], schema=pa.schema([field]))
    entry = _entries(_table(_source()), "vector")[0]
    key = spiraldb_entries._entry_key(entry, spiraldb_connector.sign_in_scope())  # pyright: ignore[reportPrivateUsage]
    frozen = spiraldb_entries._freeze(value)  # pyright: ignore[reportPrivateUsage]
    assert spiraldb_entries._charge(frozen, key) > 1024 * 1024  # pyright: ignore[reportPrivateUsage]
    assert spiraldb_entries._thaw(frozen).equals(value)  # pyright: ignore[reportPrivateUsage]

    long_key = '{"unit":"' + "u" * 4096 + '"}'
    small = spiraldb_entries._hash_charge(key, "gone")  # pyright: ignore[reportPrivateUsage]
    large = spiraldb_entries._hash_charge(key._replace(key=long_key), "gone" * 1000)  # pyright: ignore[reportPrivateUsage]
    assert large - small == (len(long_key) - len(key.key)) + (4000 - 4)

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "ENTRY_CACHE_HASH_BYTES", small * 2)
    cache = spiraldb_entries._CACHE  # pyright: ignore[reportPrivateUsage]
    found = spiraldb_entries._Fetched(None, "gone")  # pyright: ignore[reportPrivateUsage]
    for name in ("a", "b", "c"):
        _ = cache.keep(key._replace(column=name), found)
    assert [k.column for k in cache.hashes] == ["b", "c"]
    assert cache.hash_bytes == sum(size for _, size in cache.hashes.values())
    _ = cache.keep(key._replace(key=long_key), found)
    assert cache.hash_bytes <= small * 2


def test_a_read_through_a_given_client_computes_no_digest(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """Review S2 of fd64224: a read through a given client returns the bytes only:
    no content digest is computed, for several entries."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    real = spiraldb_entries.entry_content_hash

    def counting(value: pa.Table) -> Any:
        calls.append(value.num_rows)
        return real(value)

    monkeypatch.setattr(spiraldb_entries, "entry_content_hash", counting)
    given = fake_spiral_sdk.FakeClient()
    values = [e.read(client=given) for e in entries]
    assert calls == []
    assert [v.num_rows for v in values] == [1, 1, 1]


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_fetch_error_propagates_as_from_the_row_hash(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Review S3 of fd64224: a scan that fails during a batch's fetch raises where
    the first row is hashed, wrapped with its column as the row hash wraps it, the
    same as with no batch fetch; nothing is computed. Only a missing entry is a
    failed row."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    outcomes: list[tuple[type, str, type]] = []
    for batched in (True, False):
        if not batched:

            @contextlib.contextmanager
            def unbatched(entries: Any) -> Any:
                yield

            monkeypatch.setattr(spiraldb_entries, "prefetched_entries", unbatched)
        job = _count_job(tmp_path / str(batched), _source())
        with pytest.raises(BaseException) as raised:
            _run(job, orchestrator)
        error = next(
            e
            for e in _error_chain(raised.value)
            if "Failed to process column" in str(e)
        )
        assert error.__cause__ is not None
        outcomes.append((type(error), str(error), type(error.__cause__)))
    assert outcomes[0] == outcomes[1]
    assert outcomes[0] == (
        RuntimeError,
        "Failed to process column 'vector': synthetic scan failure",
        ValueError,
    )


def _source_guide() -> str:
    """Read the published source guide from the checkout."""
    page = Path(__file__).parents[3] / "docs" / "concepts" / "sources.md"
    return page.read_text()


def _run_documented_sample() -> dict[str, Any]:
    """Run the SpiralDB reference sample against the fake service."""
    blocks = _source_guide().split("```python\n")[1:]
    sample = next(b.split("```")[0] for b in blocks if "op.SpiralDBEntry" in b)
    assert 'SpiralDBTableSource("my-project-123456", "items")' in sample
    namespace: dict[str, Any] = {}
    exec(  # noqa: S102  # the documentation's own sample, against the fake
        sample.replace('"my-project-123456", "items"', f'"{_PROJECT}", "encoded"'),
        namespace,
    )
    return namespace


@pytest.mark.parametrize(
    ("column", "field_path"),
    [
        ("vector", ("block_0",)),
        ("vector", ("block_0", "norms")),
        ("embeddings", ("count",)),
    ],
)
def test_the_documented_sample_rejects_null_nested_fields(
    stored: dict[str, Any], column: str, field_path: tuple[str, ...]
) -> None:
    """Report the field that the example requires before using its value."""
    values = stored[column].to_pylist()
    parent = values[0]
    for field in field_path[:-1]:
        parent = parent[field]
    parent[field_path[-1]] = None
    _rewrite_column([True] * 3, column, pa.array(values, stored[column].type))

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        namespace = _run_documented_sample()
        name = ".".join((column, *field_path))
        with pytest.raises(ValueError, match=rf"{name} must be non-null"):
            namespace["summaries"].as_table()


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_the_documented_sample_runs(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """Review nit of fd64224: the live-only sample of the documentation (two
    reference columns and a plain one, two outputs) runs against the fake, alone and
    in a job, reading each entry it hashes with one scan."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    _rewrite_column([True, True, True], "rate", pa.array([0.0, None, 2.5]))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        namespace = _run_documented_sample()
        table = namespace["summaries"].as_table()
    assert dict(
        zip(_values(table, "count"), _values(table, "first_norm"), strict=True)
    ) == {
        10: 0.0,
        20: 2.25,
        30: 0.3125,
    }

    job = PipelineJob(name="doc", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        namespace["summarize"].pod(
            namespace["items"].select_data_columns(["vector", "embeddings", "rate"]),
            label="summarize",
        )
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    spiraldb_entries.clear_entry_cache()
    fake_spiral_sdk.count_log.clear()
    summary = _run(job, orchestrator)
    assert summary.nodes["summarize"].failed == 0
    assert sum(len(s.key_ranges or ()) for s in _entry_scans()) == 3

    items = namespace["items"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        original = items.as_table()
        original_version = items.pinned_version
        before = {name: _entries(original, name) for name in ("vector", "embeddings")}
        _rewrite_column([True, True, True], "rate", pa.array([1.0, None, 2.5]))
        assert items.check_for_new_data()
        updated = items.as_table()
        updated_version = items.pinned_version
        assert original_version is not None
        assert updated_version is not None and updated_version > original_version
        for name, entries in before.items():
            refreshed_entries = _entries(updated, name)
            assert {entry.version for entry in entries} == {original_version}
            assert {entry.version for entry in refreshed_entries} == {updated_version}
            assert [entry.content_hash() for entry in entries] == [
                entry.content_hash() for entry in refreshed_entries
            ]
        refreshed = _run(job, orchestrator).nodes["summarize"]
        result = job.nodes["summarize"].as_table()
    assert (refreshed.computed, refreshed.reused) == (1, 2)
    assert dict(
        zip(
            result.column("count").to_pylist(),
            result.column("first_norm").to_pylist(),
            strict=True,
        )
    ) == {10: 1.5, 20: 2.25, 30: 0.3125}


@pytest.mark.parametrize("column", ["vector", "embeddings"])
def test_the_documented_sample_explains_null_encoded_cells(
    stored: dict[str, Any], column: str
) -> None:
    """Reject a null decoded cell with the sample's column-specific error."""
    values = stored[column]
    nullable = pa.array([None], type=values.type)
    _rewrite_column([True] * 3, column, pa.concat_arrays([nullable, values.slice(1)]))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(ValueError, match=rf"{column} must be non-null"):
            _run_documented_sample()["summaries"].as_table()


def test_a_locator_input_distinguishes_equal_entry_content(
    stored: dict[str, Any], tmp_path: Path
) -> None:
    """Pass the locator separately when it changes the result for equal content."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    _rewrite_column([True] * 3, "vector", stored["vector"].take(pa.array([0, 0, 2])))
    entries = _entries(_table(_source()), "vector")[:2]
    assert entries[0].key != entries[1].key
    assert entries[0].content_hash() == entries[1].content_hash()
    rows: Any = [
        {"id": i, "vector": entry, "locator": entry.key}
        for i, entry in enumerate(entries)
    ]

    @function_pod(output_keys="location")
    def from_entry(vector: SpiralDBEntry) -> str:
        return vector.key

    @function_pod(output_keys="location")
    def from_locator(vector: SpiralDBEntry, locator: str) -> str:
        assert vector.key == locator
        return locator

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        source = DictSource(
            rows, tag_columns=["id"], tag_only_columns=True, source_id="locator"
        )
        job = PipelineJob(name="locator", database=DeltaTableDatabase(tmp_path / "db"))
        with job:
            from_entry.pod(source.select_data_columns(["vector"]), label="entry")
            from_locator.pod(source, label="locator")
        result = _run(job, "sync")
        locations = job.nodes["locator"].as_table().sort_by("id")
    assert result.nodes["entry"].computed == 1
    assert result.nodes["locator"].computed == 2
    assert _values(locations, "location") == [entry.key for entry in entries]
    assert "pass that locator field as a separate plain input" in " ".join(
        _source_guide().split()
    )


# --------------------------------------------------------------------------------------
# CodeRabbit on 4ce0a09 (PR 680).
# --------------------------------------------------------------------------------------


class _Events:
    """An observer recording ``<event> <node> <id>`` for every row event."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def contextualize(self, *args: Any) -> _Events:
        return self

    def create_data_logger(self, *args: Any) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        if name in {"on_data_start", "on_data_end", "on_data_crash"}:

            def record(node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
                row = tag.as_dict().get("id")
                self.events.append(f"{name.removeprefix('on_')} {node} {row}")

            return record
        if name.startswith("on_"):
            return lambda *args, **kwargs: None
        raise AttributeError(name)

    def terminal(self, node: str) -> dict[str, list[str]]:
        """Each row's end and crash events at ``node``, by row id."""
        out: dict[str, list[str]] = {}
        for event in self.events:
            kind, at, row = event.split(" ")
            if at == node and kind in {"data_end", "data_crash"}:
                out.setdefault(row, []).append(kind)
        return out


def _missing_reference(entry: SpiralDBEntry) -> SpiralDBEntry:
    """A reference to a key ``entry``'s version does not hold."""
    return SpiralDBEntry(
        entry.table_id,
        entry.version,
        '{"unit":"u7","time":"2026-01-01T12:00:00.123456Z"}',
        "vector",
        entry.service,
    )


def _picking_job(
    tmp_path: Path,
    returned: list[SpiralDBEntry],
    calls: list[int],
    *,
    pod_config: PodConfig | None = None,
) -> Any:
    """A job whose node ``pick`` returns ``returned[slot]`` for rows ``id = slot``,
    recording the slots it is called with."""
    from orcapod import PipelineJob
    from orcapod.core.function_pod import FunctionPod
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    rows: Any = [{"id": i, "slot": i, "count": 10 * i} for i in range(len(returned))]
    plain = DictSource(rows, tag_columns=["id"], tag_only_columns=True)

    def pick(slot: int, count: int) -> tuple[SpiralDBEntry, int]:
        calls.append(slot)
        return returned[slot], count

    job = PipelineJob(name="out", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        FunctionPod.from_fn(pick, output_keys=["ref", "count"], pod_config=pod_config)(
            plain, label="pick"
        )
    return job


def _run_observed(job: Any, orchestrator: str, error_policy: str, events: _Events):
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
    from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator

    cls = (
        AsyncPipelineOrchestrator
        if orchestrator == "async"
        else SyncPipelineOrchestrator
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return job.run(
            orchestrator=cls(error_policy=error_policy),  # pyright: ignore[reportArgumentType]
            observer=events,  # pyright: ignore[reportArgumentType]
        )


def test_a_fetching_output_is_committed_at_the_configured_row_interval(
    stored: dict[str, Any], tmp_path: Path
) -> None:
    """Open a fresh database per row to observe committed records, not queued writes."""
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")
    job = _picking_job(tmp_path, entries, [])
    committed: list[list[int]] = []

    class ReadsCommitted(_Events):
        """Observe which previous records are durable when the next row starts."""

        def on_data_start(self, label: str, tag: Any, data: Any) -> None:
            if label == "pick":
                store = DeltaTableDatabase(tmp_path / "db")
                paths = [
                    p
                    for p in store.list_table_paths()
                    if p[1] == "pick" and p[-1].startswith("pdb")
                ]
                table = store.get_all_records(paths[0]) if paths else None
                committed.append([] if table is None else sorted(_values(table, "id")))

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        job.run(observer=ReadsCommitted(), commit_every_rows=1)
    assert committed == [[], [0], [0, 1]]


@pytest.mark.parametrize("commit_every_rows", [1, 10])
def test_raw_interruption_commits_only_submitted_pipeline_records(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    commit_every_rows: int,
) -> None:
    """Read committed records through a fresh handle after an interrupted batch."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")
    job = _picking_job(tmp_path, entries, [])
    original = FunctionJobNode._process_data_internal  # pyright: ignore[reportPrivateUsage]
    fetch = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    stop = KeyboardInterrupt("synthetic interruption")
    fetches: list[int] = []
    settled: list[tuple[int, Exception]] = []

    class SettlesCrash(_Events):
        def on_data_crash(
            self, label: str, tag: Any, data: Any, error: Exception
        ) -> None:
            """Settle a crashed row through the observer's Exception contract."""
            if label == "pick":
                try:
                    raise error
                except Exception as notification:
                    settled.append((tag.as_dict()["id"], notification))

    def fetch_entries(batch: Any, *args: Any, **kwargs: Any) -> None:
        """Count any entry reads attempted before or during interruption."""
        fetches.append(len(batch))
        fetch(batch, *args, **kwargs)

    def interrupt(self: Any, tag: Any, data: Any, **kwargs: Any) -> Any:
        """Interrupt the third computation while earlier results are still held."""
        if tag.as_dict()["id"] == 2:
            raise stop
        return original(self, tag, data, **kwargs)

    monkeypatch.setattr(FunctionJobNode, "_process_data_internal", interrupt)
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    monkeypatch.setattr(spiraldb_entries, "_fetch", fetch_entries)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(KeyboardInterrupt) as raised:
            job.run(commit_every_rows=commit_every_rows, observer=SettlesCrash())
    assert raised.value is stop
    store = DeltaTableDatabase(tmp_path / "db")
    committed = [
        row
        for path in store.list_table_paths()
        if path[1] == "pick" and path[-1].startswith("pdb")
        if (table := store.get_all_records(path)) is not None
        for row in _values(table, "id")
    ]
    assert sorted(committed) == ([0, 1] if commit_every_rows == 1 else [])
    assert fetches == ([1, 1] if commit_every_rows == 1 else [])
    assert [row for row, _ in settled] == ([2] if commit_every_rows == 1 else [0, 1, 2])
    assert all(notification.__cause__ is stop for _, notification in settled)


@pytest.mark.parametrize("observer_error", [RuntimeError, KeyboardInterrupt])
def test_interrupted_batch_records_prior_rows_if_an_end_observer_fails(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    observer_error: type[BaseException],
) -> None:
    """Verify submission order and committed records after an observer fails."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")
    job = _picking_job(tmp_path, entries, [])
    write = FunctionJobNode._write_pipeline_record  # pyright: ignore[reportPrivateUsage]
    original = KeyboardInterrupt("third row interrupted")
    ended: list[int] = []
    written: list[int] = []
    writes_seen_at_end: list[list[int]] = []

    def record(self: FunctionJobNode, key: bytes, table: pa.Table, *args: Any) -> None:
        """Track queued writes; a fresh database later verifies the commit."""
        write(self, key, table, *args)
        written.extend(_values(table, "id"))

    class Observer(_Events):
        """Record submission order and fail on the first row's end."""

        def on_data_start(self, label: str, tag: Any, data: Any) -> None:
            """Interrupt at an observer hook while two completed rows are held."""
            if label == "pick" and tag.as_dict()["id"] == 2:
                raise original

        def on_data_end(self, label: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Observe queued records before failing during interruption cleanup."""
            if label == "pick":
                row_id = tag.as_dict()["id"]
                ended.append(row_id)
                writes_seen_at_end.append(written.copy())
                if row_id == 0:
                    raise observer_error("observer failed during cleanup")

    monkeypatch.setattr(FunctionJobNode, "_write_pipeline_record", record)
    with pytest.raises(KeyboardInterrupt) as raised:
        job.run(commit_every_rows=10, observer=Observer())
    assert raised.value is original
    store = DeltaTableDatabase(tmp_path / "db")
    (path,) = [
        p
        for p in store.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    table = store.get_all_records(path)
    assert table is not None
    assert sorted(_values(table, "id")) == [0, 1]
    assert ended == [0, 1]
    assert writes_seen_at_end == [[0, 1], [0, 1]]
    assert any("observer failed during cleanup" in note for note in original.__notes__)


def test_an_interrupting_sync_end_observer_preserves_the_remaining_records(
    stored: dict[str, Any], tmp_path: Path
) -> None:
    """Keep the entire computed batch durable if its first end callback interrupts."""
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")[:2]
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    original = KeyboardInterrupt("first end callback interrupted")

    class Observer(_Events):
        """Interrupt on the first row's only end notification."""

        def on_data_end(self, label: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Interrupt normal synchronous finalization at the first row's end."""
            super().__getattr__("on_data_end")(label, tag, *args, **kwargs)
            if label == "pick" and tag.as_dict()["id"] == 0:
                raise original

    observer = Observer()
    with pytest.raises(KeyboardInterrupt) as raised:
        _run_observed(job, "sync", "continue", observer)
    assert raised.value is original
    assert calls == [0, 1]
    assert observer.terminal("pick").get("0") == ["data_end"]
    # Reopen the database so buffered writes cannot satisfy the assertion.
    store = DeltaTableDatabase(tmp_path / "db")
    (path,) = [
        p
        for p in store.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    table = store.get_all_records(path)
    assert table is not None
    assert sorted(_values(table, "id")) == [0, 1]


@pytest.mark.parametrize(
    "load_only", [False, True], ids=["sync-continue", "async-load-only"]
)
def test_a_missing_reference_in_a_plain_tag_is_a_row_outcome(
    stored: dict[str, Any], tmp_path: Path, load_only: bool
) -> None:
    """Apply the missing-entry policy even when only the tag needs an entry fetch."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
    from orcapod.sources import DictSource

    entry = _entries(_table(_source()), "vector")[0]
    rows: Any = [
        {"id": i, "ref": ref, "value": i}
        for i, ref in enumerate([entry, _missing_reference(entry), entry])
    ]
    source = DictSource(
        rows, source_id="plain-tag", tag_columns=["id", "ref"], tag_only_columns=True
    )
    assert source.keys()[1] == ("value",)
    calls: list[int] = []

    @function_pod(output_keys="result")
    def use(value: int) -> int:
        """Save an ordinary result for each valid tag."""
        calls.append(value)
        return value

    job = PipelineJob(name="plain-tag", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        use.pod(source, label="use")
    events = _Events()
    if load_only:
        _run(job, "async")
        summary = job.run(load_only=True, orchestrator=AsyncPipelineOrchestrator())
        assert summary.nodes["use"].not_stored == 1
        assert summary.nodes["use"].failed == 0
    else:
        summary = _run_observed(job, "sync", "continue", events)
        assert summary.nodes["use"].failed == 1
        assert events.terminal("use") == {
            "0": ["data_end"],
            "1": ["data_crash"],
            "2": ["data_end"],
        }
    assert sorted(calls) == [0, 2]
    assert sorted(_values(job.nodes["use"].as_table(), "id")) == [0, 2]


@pytest.mark.parametrize("fetching", [False, True], ids=["ordinary", "fetching"])
@pytest.mark.parametrize("fails", [False, True], ids=["succeeds", "observer-fails"])
def test_async_end_observer_precedes_pipeline_record_and_delivery(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fetching: bool,
    fails: bool,
) -> None:
    """Keep async observer, record submission, and downstream delivery in that order."""
    from orcapod import PipelineJob
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource
    from orcapod.system_constants import constants

    entry = _entries(_table(_source()), "vector")[0]
    order: list[str] = []
    original = RuntimeError("end observer refused delivery")
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]
    execute = FunctionJobNode.async_execute

    @function_pod(output_keys=("result", "count"))
    def reference(value: int) -> tuple[SpiralDBEntry, int]:
        """Produce a result whose hash reads a reference."""
        return entry, value

    @function_pod(output_keys=("result", "count"))
    def scalar(value: int) -> tuple[int, int]:
        """Produce the ordinary output used to check the existing ordering."""
        return value, value

    @function_pod(output_keys="seen")
    def consume(count: int) -> int:
        """Record actual receipt by the next function."""
        order.append("downstream")
        return count

    def record(self: FunctionJobNode, tag: Any, *args: Any, **kwargs: Any) -> None:
        """Record pipeline submission for the producing node."""
        add_record(self, tag, *args, **kwargs)
        if self.label == "produce":
            order.append("record")

    class TraceWriter:
        """Trace the producer's outgoing channel without changing delivery."""

        def __init__(self, writer: Any) -> None:
            self.writer = writer

        async def send(self, item: Any) -> None:
            """Log the send even if the consumer has yet to resume."""
            order.append("send")
            await self.writer.send(item)

        async def close(self) -> None:
            """Forward closure to the real channel."""
            await self.writer.close()

    async def trace_output(
        self: FunctionJobNode, input_channel: Any, output: Any, **kwargs: Any
    ) -> None:
        """Wrap only the producer's downstream writer."""
        writer = TraceWriter(output) if self.label == "produce" else output
        await execute(self, input_channel, writer, **kwargs)

    class Observer(_Events):
        """Record the producer's end and optionally stop its delivery."""

        def on_data_end(self, label: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Raise before the producer can send when the observer fails."""
            if label == "produce":
                order.append("end")
                if fails:
                    raise original

    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    monkeypatch.setattr(FunctionJobNode, "async_execute", trace_output)
    job = PipelineJob(
        name="delivery-order", database=DeltaTableDatabase(tmp_path / "db")
    )
    with job:
        producer = reference if fetching else scalar
        output = producer.pod(DictSource([{"value": 7}]), label="produce")
        consume.pod(output, label="consume")
    if fails:
        with pytest.raises(BaseException) as raised:
            _run_observed(job, "async", "continue", Observer())
        assert any(error is original for error in _error_chain(raised.value))
    else:
        _run_observed(job, "async", "continue", Observer())

    # Read through a fresh handle to observe only committed pipeline records.
    store = DeltaTableDatabase(tmp_path / "db")
    node_hash = job.nodes["produce"].content_hash().to_prefixed_digest()
    committed = sum(
        _values(table, constants.NODE_CONTENT_HASH_COL).count(node_hash)
        for path in store.list_table_paths()
        if path[-1].startswith("pdb")
        and (table := store.get_all_records(path)) is not None
    )
    assert committed == (0 if fails else 1)
    assert order == (["end"] if fails else ["end", "record", "send", "downstream"])


def test_warm_instance_cache_survives_payload_failure(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reuse stored instances even when an entry payload cannot be read."""
    from orcapod import PipelineJob
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    calls: list[str] = []
    entries = _entries(_table(_source()), "vector")
    rows: Any = [{"id": i, "vector": entry} for i, entry in enumerate(entries)]
    source = DictSource(
        rows, tag_columns=["id"], source_id="warm", tag_only_columns=True
    )
    assert source.keys()[1] == ("vector",)

    @function_pod(output_keys="key")
    def use(vector: SpiralDBEntry) -> str:
        """Record execution and return the reference key without reading it."""
        calls.append(vector.key)
        return vector.key

    job = PipelineJob(name="warm", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        use.pod(source, label="use")
    node = job.nodes["use"]
    held = list(source.iter_data())
    # An unknown sign-in scope bypasses the shared payload cache between runs.
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    first = node.execute(source).as_table()
    assert first.num_rows == 3
    assert all(
        data is pair[1]
        for (_, data), pair in zip(held, source.iter_data(), strict=True)
    )

    def unavailable(*args: Any, **kwargs: Any) -> Never:
        """Fail any attempt to read an entry after the first run."""
        raise RuntimeError("entry service unavailable")

    monkeypatch.setattr(spiraldb_entries, "scan_keys", unavailable)
    node.clear_cache()
    assert node.execute(source).as_table().equals(first)
    assert len(calls) == 3


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_projected_function_inputs_reuse_batch_hashes(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    orchestrator: str,
) -> None:
    """Fetch cold projected keys once and skip fetching on warm sync cache hits."""
    from orcapod import PipelineJob
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    rows: Any = [{"id": i, "vector": entry} for i, entry in enumerate(entries)]
    plain = DictSource(
        rows,
        tag_columns=["id"],
        source_id="projected",
    )
    assert set(plain.keys()[1]) == {"id", "vector"}
    calls: list[str] = []

    @function_pod(output_keys="key")
    def use(vector: SpiralDBEntry) -> str:
        """Return the reference key after the cache lookup hashes the projection."""
        calls.append(vector.key)
        return vector.key

    job = PipelineJob(name="projected", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        use.pod(plain, label="use")
    # Bypass the shared payload cache so a read outside the batch is visible.
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    fake_spiral_sdk.count_log.clear()
    summary = _run(job, orchestrator)
    assert summary.nodes["use"].failed == 0
    ranges = [len(scan.key_ranges or ()) for scan in _entry_scans()]
    assert sum(ranges) == 3
    if orchestrator == "sync":
        assert ranges == [3]
        # A warm instance-cache hit must bypass even a fetching projection.
        node = job.nodes["use"]
        expected = node.execute(plain).as_table()
        calls_before = calls.copy()

        def unavailable(*args: Any, **kwargs: Any) -> Never:
            """Fail if the warm run attempts to hash a fresh projection."""
            raise RuntimeError("entry service unavailable")

        monkeypatch.setattr(spiraldb_entries, "scan_keys", unavailable)
        node.clear_cache()
        assert node.execute(plain).as_table().equals(expected)
        assert calls == calls_before


def test_a_cache_publication_failure_keeps_later_batch_hashes(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check that a cache publication failure leaves the batch's digests usable."""
    from orcapod.core.sources import spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    freeze = spiraldb_entries._freeze  # pyright: ignore[reportPrivateUsage]
    attempts = 0

    def fail_second(value: pa.Table) -> bytes:
        """Fail only cache serialization, after the second digest was computed."""
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            raise ValueError("synthetic freeze failure")
        return freeze(value)

    monkeypatch.setattr(spiraldb_entries, "_freeze", fail_second)
    with SpiralDBEntry.prefetched(entries):
        hashes = [entry.content_hash() for entry in entries]
    assert attempts == 3
    assert hashes == [entry_content_hash(entry.scan().to_table()) for entry in entries]


def test_a_repeated_input_does_not_reuse_a_result_that_failed_its_hash(
    stored: dict[str, Any], tmp_path: Path
):
    """CodeRabbit on 4ce0a09 (function_node.py:3151): an input given twice in one sync
    run, whose result names a missing entry, fails at both occurrences: the second
    does not take the first's result before it was hashed. Rows with a valid result
    around them are recorded."""
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], _missing_reference(entries[0])], calls)
    node = job.nodes["pick"]
    repeated = ArrowTableStream(
        pa.table({"id": [1, 0, 1], "slot": [1, 0, 1], "count": [10, 0, 10]}),
        tag_columns=["id"],
    )
    events = _Events()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        output = node.execute(repeated, observer=events, error_policy="continue")  # pyright: ignore[reportArgumentType]
        rows = output.as_table()
    assert rows.column("id").to_pylist() == [0]
    assert events.terminal("pick") == {
        "1": ["data_crash", "data_crash"],
        "0": ["data_end"],
    }
    assert sorted(calls) == [0, 1]


def test_sync_cache_exposes_held_results_only_after_recording(
    stored: dict[str, Any], tmp_path: Path
):
    """An observer sees neither a valid nor a missing result before hashing."""
    entry = _entries(_table(_source()), "vector")[0]
    calls: list[int] = []
    job = _picking_job(tmp_path, [entry, _missing_reference(entry), entry], calls)
    node = job.nodes["pick"]
    instances: dict[int, bytes] = {}
    seen: dict[str, set[int]] = {}

    class ReadsCache(_Events):
        """Record what the cache exposes during each row event."""

        def snapshot(self, event: str) -> None:
            """Read the results for every instance seen so far."""
            found = node.get_cached_results(list(instances.values()))
            seen[event] = {row for row, eid in instances.items() if eid in found}

        def on_data_start(self, label: str, tag: Any, data: Any) -> None:
            if label == "pick":
                row = tag.as_dict()["id"]
                instances[row] = node.compute_instance_id(tag, data)
                self.snapshot(f"start {row}")

        def on_data_end(self, label: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            if label == "pick":
                self.snapshot(f"end {tag.as_dict()['id']}")

        def on_data_crash(self, label: str, tag: Any, data: Any, exc: Any) -> None:
            if label == "pick":
                self.snapshot(f"crash {tag.as_dict()['id']}")

    summary = _run_observed(job, "sync", "continue", ReadsCache())
    assert summary.nodes["pick"].failed == 1
    assert seen == {
        "start 0": set(),
        "start 1": set(),
        "start 2": set(),
        "end 0": {0},
        "crash 1": {0},
        "end 2": {0, 2},
    }


def test_a_fatal_error_keeps_the_records_of_the_rows_held_before_it(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 4ce0a09 (function_node.py:3171): when a later row's database
    write fails, the rows held before it are recorded first, and the run raises
    that row's error; a load-only run then finds them."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.errors import OrcapodDatabaseError

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)
    real = FunctionJobNode._process_data_internal  # pyright: ignore[reportPrivateUsage]

    def failing_third(self: Any, tag: Any, data: Any, **kwargs: Any) -> Any:
        if tag.as_dict()["id"] == 2:
            raise OrcapodDatabaseError("synthetic write failure")
        return real(self, tag, data, **kwargs)

    monkeypatch.setattr(FunctionJobNode, "_process_data_internal", failing_third)
    with pytest.raises(BaseException) as raised:
        _run(job, "sync")
    assert any("synthetic write failure" in str(e) for e in _error_chain(raised.value))
    monkeypatch.setattr(FunctionJobNode, "_process_data_internal", real)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        summary = job.run(load_only=True)
        table = job.nodes["pick"].as_table()
    assert sorted(table.column("id").to_pylist()) == [0, 1]
    assert summary.nodes["pick"].failed == 0


def test_fail_fast_stops_before_computing_the_row_after_a_failed_result(
    stored: dict[str, Any], tmp_path: Path
):
    """CodeRabbit on 4ce0a09 (function_node.py:3183): under ``fail_fast`` a sync run
    hashes each result before the next row runs, so the first failure stops the run
    before any later row is computed."""
    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    returned = [entries[0], _missing_reference(entries[0]), entries[1], entries[2]]
    job = _picking_job(tmp_path, returned, calls)
    with pytest.raises(BaseException) as raised:
        _run(job, "sync", "fail_fast")
    assert any(
        isinstance(e, SpiralDBEntryMissingError) for e in _error_chain(raised.value)
    )
    assert calls == [0, 1]


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_row_whose_result_names_a_missing_entry_has_one_terminal_event(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
):
    """CodeRabbit on 4ce0a09 (function_node.py:5263): a computed row whose result
    names a missing entry is reported as a crash only, never also as ended; every
    other row ends once."""
    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    returned = [entries[0], _missing_reference(entries[0]), entries[1], entries[2]]
    job = _picking_job(tmp_path, returned, calls)
    events = _Events()
    summary = _run_observed(job, orchestrator, "continue", events)
    assert summary.nodes["pick"].failed == 1
    assert events.terminal("pick") == {
        "0": ["data_end"],
        "1": ["data_crash"],
        "2": ["data_end"],
        "3": ["data_end"],
    }


def test_a_stored_result_naming_a_missing_entry_has_one_terminal_event(
    stored: dict[str, Any], tmp_path: Path
):
    """CodeRabbit on 4ce0a09 (function_node.py:5206): in ephemeral mode, a result
    the persistent store holds that names a missing entry is reported as a crash
    only on the async path, never also as ended."""
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.types import NodeConfig

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    returned = [entries[0], _missing_reference(entries[0]), entries[1]]
    job = _picking_job(tmp_path, returned, calls)
    first = _run(job, "async")
    assert first.nodes["pick"].failed == 1
    node = job.nodes["pick"]
    node.node_config = NodeConfig(is_result_ephemeral=True)
    node.set_ephemeral_database(InMemoryArrowDatabase())
    events = _Events()
    calls.clear()
    summary = _run_observed(job, "async", "continue", events)
    assert 1 not in calls  # its stored result answered it
    assert summary.nodes["pick"].failed == 1
    assert events.terminal("pick") == {
        "0": ["data_end"],
        "1": ["data_crash"],
        "2": ["data_end"],
    }


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_fetch_error_hashing_a_result_stops_the_run(
    stored: dict[str, Any],
    tmp_path: Path,
    orchestrator: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """CodeRabbit on 4ce0a09 (function_node.py:5263): only a missing entry fails a
    row; a scan that fails while a result's references are hashed stops the run,
    also under ``continue``."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    with pytest.raises(BaseException) as raised:
        _run(job, orchestrator, "continue")
    assert any("synthetic scan failure" in str(e) for e in _error_chain(raised.value))


def test_a_later_failure_in_a_group_keeps_an_earlier_entrys_hash(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 4ce0a09 (spiraldb_entries.py:575) and on 836fb1f
    (spiraldb_entries.py:588): when computing one entry's digest fails, that entry
    alone raises inside the batch; the entries of its group before and after it keep
    the hash they have alone."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    alone = [e.content_hash() for e in entries]
    spiraldb_entries.clear_entry_cache()
    real = spiraldb_entries.entry_content_hash
    seen: list[int] = []

    def second_fails(value: pa.Table) -> Any:
        seen.append(1)
        if len(seen) == 2:
            raise ValueError("synthetic digest failure")
        return real(value)

    monkeypatch.setattr(spiraldb_entries, "entry_content_hash", second_fails)
    with SpiralDBEntry.prefetched(entries):
        monkeypatch.setattr(spiraldb_entries, "entry_content_hash", real)
        assert entries[0].content_hash() == alone[0]
        with pytest.raises(ValueError, match="synthetic digest failure"):
            entries[1].content_hash()
        assert entries[2].content_hash() == alone[2]


def test_a_held_batch_error_keeps_no_traceback_and_is_raised_afresh(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 4ce0a09 (spiraldb_entries.py:698): a fetch error held for a batch
    keeps no traceback (no fetch frames, no scan), and each hash raises a new error
    of the same type and message, so the held one never grows."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")[:2]

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    with SpiralDBEntry.prefetched(entries):
        batch = spiraldb_entries._BATCH.get()  # pyright: ignore[reportPrivateUsage]
        assert batch is not None
        held = [
            h for h in (batch.outcomes[e] for e in entries) if isinstance(h, ValueError)
        ]
        assert len(held) == len(entries)
        assert all(h.__traceback__ is None for h in held)
        raised: list[BaseException] = []
        for _ in range(2):
            for entry in entries:
                with pytest.raises(ValueError, match="synthetic scan failure") as error:
                    entry.content_hash()
                raised.append(error.value)
        assert all(h.__traceback__ is None for h in held)
        assert all(r is not h for r in raised for h in held)


def test_a_batch_serves_only_the_sign_in_it_was_fetched_under(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 4ce0a09 (spiraldb_entries.py:745): after the sign-in changes
    inside a batch, its outcomes are not used: hashing an entry fetches it again under
    the new sign-in, and a batch nested under it inherits nothing."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    monkeypatch.setenv("SPIRAL_TOKEN", "first")
    spiraldb_entries.clear_entry_cache()
    with SpiralDBEntry.prefetched(entries):
        fake_spiral_sdk.count_log.clear()
        first = [e.content_hash() for e in entries]
        assert _entry_scans() == []
        monkeypatch.setenv("SPIRAL_TOKEN", "second")
        assert entries[0].content_hash() == first[0]
        assert [len(s.key_ranges or ()) for s in _entry_scans()] == [1]
        fake_spiral_sdk.count_log.clear()
        with SpiralDBEntry.prefetched(entries[1:]):
            assert [len(s.key_ranges or ()) for s in _entry_scans()] == [2]
        monkeypatch.setenv("SPIRAL_TOKEN", "first")
        fake_spiral_sdk.count_log.clear()
        assert [e.content_hash() for e in entries] == first
        assert _entry_scans() == []


@pytest.mark.parametrize("rows", [1, 3])
def test_a_reference_that_cannot_be_read_names_its_column(rows: int):
    """CodeRabbit on 4ce0a09 (arrow_hashers.py:153): a stored reference that is not a
    valid reference raises naming its column, in a table of one row and of several
    (whose references are gathered for a batch fetch first)."""
    from orcapod.contexts import get_default_context

    good = {
        "table_id": "t",
        "version": 1,
        "key": '{"k":1}',
        "column": "v",
        "service": "https://api.fake.invalid",
    }
    values = [{**good, "table_id": None}] + [good] * (rows - 1)
    ext = LogicalSpiralDBEntry().get_arrow_extension_type()
    storage = pa.array(values, type=ext.storage_type)
    table = pa.table({"refs": pa.ExtensionArray.from_storage(ext, storage)})
    with pytest.raises(RuntimeError, match="Failed to process column 'refs'"):
        get_default_context().arrow_hasher.hash_table(table)


def test_named_arrow_source_projects_ordinary_data_without_validating_reference_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orcapod.contexts import get_default_context

    def hash_unexpectedly(*args: object, **kwargs: object) -> Never:
        pytest.fail("construction and projection must not hash or fetch entry values")

    monkeypatch.setattr(
        get_default_context().arrow_hasher, "hash_table", hash_unexpectedly
    )
    ext = LogicalSpiralDBEntry().get_arrow_extension_type()
    reference = {
        "table_id": "table",
        "version": 1,
        "key": '{"key":1}',
        "column": "value",
        "service": "https://api.fake.invalid",
    }
    table = pa.table(
        {
            "region": ["north", "south"],
            "sample": [1, 2],
            "refs": pa.ExtensionArray.from_storage(
                ext, pa.array([reference] * 2, ext.storage_type)
            ),
            "attrs": pa.array([[("a", 1)], []], pa.map_(pa.string(), pa.int64())),
            "value": [10, 20],
        }
    )

    source = ArrowTableSource(
        table,
        tag_columns=["region", "sample"],
        tag_only_columns=True,
        source_id="named",
    )
    assert source.select_data_columns(["value"]).as_table().column(
        "value"
    ).to_pylist() == [10, 20]


def test_a_reference_column_declared_stored_is_not_prefetched():
    """CodeRabbit on 4ce0a09 (prefetch.py:217): only a column hashed by value is
    prefetched; the same extension name declared ``stored`` is hashed as stored and
    fetches nothing."""
    from orcapod.contexts import get_default_context
    from orcapod.hashing.prefetch import prefetched_columns
    from orcapod.logical_types.registry import make_arrow_extension_type
    from orcapod.logical_types.spiraldb_entry_type import (
        SPIRALDB_ENTRY_EXTENSION_NAME,
        SPIRALDB_ENTRY_STORAGE,
    )

    context = get_default_context()
    live = LogicalSpiralDBEntry().get_arrow_extension_type()
    as_stored = make_arrow_extension_type(
        SPIRALDB_ENTRY_EXTENSION_NAME,
        SPIRALDB_ENTRY_STORAGE,
        b'{"value_hash":"stored","version":1}',
    )()  # pyright: ignore[reportCallIssue]
    schema = pa.schema([("by_value", live), ("stored", as_stored), ("b", live)])
    found = prefetched_columns(schema, context.type_converter, context.semantic_hasher)
    assert sorted(found) == ["b", "by_value"]


def test_a_forked_child_keeps_trust_but_no_client_cache_or_held_lock(
    stored: dict[str, Any],
):
    """CodeRabbit on 4ce0a09 (review body, fork hook): the hooks a forked child runs
    give it new locks for the trusted addresses, the clients held for references and
    the entry cache (a parent thread may have held any of them), keep the trusted
    addresses, and hold no client and no entry of the parent."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases.spiraldb_keyed import connector

    entries = _entries(_table(_source()), "vector")[:2]
    _ = [e.content_hash() for e in entries]
    _ = [e.read() for e in entries]
    assert connector._SERVICE_CLIENTS  # pyright: ignore[reportPrivateUsage]
    trusted = set(connector._TRUSTED_SERVICES)  # pyright: ignore[reportPrivateUsage]
    held = [
        connector._trusted_services_lock,  # pyright: ignore[reportPrivateUsage]
        connector._service_clients_lock,  # pyright: ignore[reportPrivateUsage]
        spiraldb_entries._CACHE.lock,  # pyright: ignore[reportPrivateUsage]
    ]
    for lock in held:
        assert lock.acquire(blocking=False)
    try:
        connector._forget_in_child()  # pyright: ignore[reportPrivateUsage]
        spiraldb_entries._forget_in_child()  # pyright: ignore[reportPrivateUsage]
        fresh = [
            connector._trusted_services_lock,  # pyright: ignore[reportPrivateUsage]
            connector._service_clients_lock,  # pyright: ignore[reportPrivateUsage]
            spiraldb_entries._CACHE.lock,  # pyright: ignore[reportPrivateUsage]
        ]
        assert all(new is not old and not new.locked() for new, old in zip(fresh, held))
        assert spiraldb_entries._CACHE.lock is fresh[2]  # pyright: ignore[reportPrivateUsage]
        assert connector._TRUSTED_SERVICES == trusted  # pyright: ignore[reportPrivateUsage]
        assert connector._SERVICE_CLIENTS == {}  # pyright: ignore[reportPrivateUsage]
        cache = spiraldb_entries._CACHE  # pyright: ignore[reportPrivateUsage]
        assert not cache.hashes and not cache.values
        fake_spiral_sdk.count_log.clear()
        assert entries[0].read().num_rows == 1
        assert [len(s.key_ranges or ()) for s in _entry_scans()] == [1]
    finally:
        for lock in held:
            lock.release()


# --------------------------------------------------------------------------------------
# Delta review of 836fb1f (PR 680).
# --------------------------------------------------------------------------------------


def _other_column(entry: SpiralDBEntry, column: str) -> SpiralDBEntry:
    """``entry`` naming another column."""
    return SpiralDBEntry(
        entry.table_id, entry.version, entry.key, column, entry.service
    )


def test_a_reference_to_a_missing_column_fails_only_itself(stored: dict[str, Any]):
    """Delta review D1 of 836fb1f: a reference to a column its version does not have
    fails at its own hash, naming the column; good references of the same table
    version beside it (the same key, another key) hash as they do alone."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    alone = [e.content_hash() for e in entries[:2]]
    misspelled = [_other_column(entries[0], "vectr"), _other_column(entries[1], "nope")]
    for bad in misspelled:
        spiraldb_entries.clear_entry_cache()
        with pytest.raises(ValueError, match=repr(bad.column)):
            bad.content_hash()
    spiraldb_entries.clear_entry_cache()
    fake_spiral_sdk.count_log.clear()
    with SpiralDBEntry.prefetched([entries[0], *misspelled, entries[1]]):
        assert [e.content_hash() for e in entries[:2]] == alone
        for bad in misspelled:
            with pytest.raises(ValueError, match=repr(bad.column)):
                bad.content_hash()
    assert [len(s.key_ranges or ()) for s in _entry_scans()] == [2]


def _input_failing_after_one_row(source: Any, events: list[str]) -> Any:
    """A stream over ``source`` that yields its first row, then fails when asked for
    the next."""

    class Input:
        def __getattr__(self, name: str) -> Any:
            return getattr(source, name)

        def iter_data(self) -> Any:
            events.append("yield first row")
            yield next(iter(source.iter_data()))
            events.append("read next row")
            raise RuntimeError("synthetic input iteration failure")

    return Input()


@pytest.mark.parametrize("load_only", [False, True])
def test_a_plain_input_is_hashed_row_by_row_before_the_next_is_read(load_only: bool):
    """Delta review D2 of 836fb1f: an input with no column whose hash fetches is not
    read ahead: each row is hashed before the next row is asked for, so a failing hash
    of the first row is raised and the next row is never read, on the sync run and the
    load-only run, as on main. Two rows, two data columns."""
    from orcapod import PipelineJob
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.sources import DictSource

    @function_pod(output_keys=("out",))
    def add(n: int, m: int) -> int:
        return n + m

    source = DictSource(
        [{"id": 1, "n": 1, "m": 3}, {"id": 2, "n": 2, "m": 4}],
        tag_columns=["id"],
        tag_only_columns=True,
        source_id="plain",
    )
    job = PipelineJob(name="plain-order", database=InMemoryArrowDatabase())
    with job:
        add.pod(source, label="add")
    node: Any = job.nodes["add"]
    events: list[str] = []

    def cannot_hash(*args: Any) -> bytes:
        events.append("hash first row")
        raise ValueError("synthetic row hash failure")

    node._compute_instance_id = cannot_hash  # the run's per-row path
    with pytest.raises(ValueError, match="synthetic row hash failure"):
        node.execute(_input_failing_after_one_row(source, events), load_only=load_only)
    assert events == ["yield first row", "hash first row"]


def test_prefetch_refuses_an_untrusted_service_before_signing_in(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """Delta review D3 of 836fb1f: ``SpiralDBEntry.prefetch`` refuses a reference to
    a service this process never reached, as ``read`` does, before any client is
    made, also when trusted references are beside it; trusted ones alone still
    prefetch."""
    from orcapod.errors import SpiralDBUntrustedServiceError

    entries = _entries(_table(_source()), "vector")
    others = [_elsewhere(e, "https://elsewhere.invalid") for e in entries[:2]]
    made: list[object] = []

    class Recording(fake_spiral_sdk.FakeClient):
        def __init__(self, **kwargs: Any) -> None:
            made.append(kwargs.get("api_url"))
            super().__init__(**kwargs)

    monkeypatch.setattr(fake_spiral_sdk.fake_module, "Client", Recording)
    for batch in (others, [entries[0], *others]):
        with pytest.raises(SpiralDBUntrustedServiceError, match=r"client="):
            SpiralDBEntry.prefetch(batch)
    assert made == []
    fake_spiral_sdk.count_log.clear()
    SpiralDBEntry.prefetch(entries)
    assert [len(s.key_ranges or ()) for s in _entry_scans()] == [3]


def test_an_async_node_reads_at_most_256_rows_per_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Apply the async batch bound even when the source reads more rows at once."""
    from orcapod import PipelineJob
    from orcapod.databases import InMemoryArrowDatabase

    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 1000)
    count = 257
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = project.create_table("default.encoded", key_schema=_key_schema())
        picks = pa.array([i % 3 for i in range(count)])
        rows = (
            _plain_rows()
            .take(picks)
            .set_column(
                0,
                "unit",
                pa.array([f"u{i:03}" for i in range(count)], pa.large_string()),
            )
        )
        table.write(rows)
        table.write_encoded(
            "vector",
            _encoded_values(0).take(picks),
            pa.field("vector", _STORAGE, metadata=_ENCODING),
        )

    @function_pod(output_keys=("size",))
    def size(vector: SpiralDBEntry, rate: float | None) -> int:
        return len(vector.key) + int(rate or 0)

    for orchestrator in ("async", "sync"):
        job = PipelineJob(name=orchestrator, database=InMemoryArrowDatabase())
        with job:
            size.pod(_source().select_data_columns(["vector", "rate"]), label="size")
        import orcapod.core.sources.spiraldb_entries as spiraldb_entries

        spiraldb_entries.clear_entry_cache()
        fake_spiral_sdk.count_log.clear()
        summary = _run(job, orchestrator)
        assert summary.nodes["size"].failed == 0
        ranges = [len(scan.key_ranges or ()) for scan in _entry_scans()]
        assert sum(ranges) == count
        if orchestrator == "async":
            assert max(ranges) <= 256
        else:
            assert ranges == [count]


def test_a_batch_serves_only_its_own_process_while_open(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 836fb1f (spiraldb_entries.py:521 and :757): a batch's outcomes
    serve only the process that fetched them, while its block is open. A forked
    child (another process id) inside the block, and a task that hashes after the
    block closed, do not take a held error; they fetch the entries again, and a
    batch nested in the child inherits nothing."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")[:2]
    alone = [e.content_hash() for e in entries]
    real_scan = spiraldb_entries.scan_keys

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic transient failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    with SpiralDBEntry.prefetched(entries):
        monkeypatch.setattr(spiraldb_entries, "scan_keys", real_scan)
        with pytest.raises(ValueError, match="synthetic transient failure"):
            entries[0].content_hash()
        parent = os.getpid()
        monkeypatch.setattr(spiraldb_entries.os, "getpid", lambda: parent + 1)
        spiraldb_entries.clear_entry_cache()
        assert [e.content_hash() for e in entries] == alone
        spiraldb_entries.clear_entry_cache()
        fake_spiral_sdk.count_log.clear()
        with SpiralDBEntry.prefetched(entries):
            assert [len(s.key_ranges or ()) for s in _entry_scans()] == [2]
        monkeypatch.setattr(spiraldb_entries.os, "getpid", lambda: parent)

    async def outlives() -> list[Any]:
        monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
        release = asyncio.Event()

        async def late_hash() -> list[Any]:
            await release.wait()
            return [e.content_hash() for e in entries]

        spiraldb_entries.clear_entry_cache()
        with SpiralDBEntry.prefetched(entries):
            task = asyncio.ensure_future(late_hash())
        monkeypatch.setattr(spiraldb_entries, "scan_keys", real_scan)
        release.set()
        return await task

    assert asyncio.run(outlives()) == alone


def test_a_fork_while_a_nested_batch_reads_its_entries_inherits_nothing(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """Final delta review of b4a1c3a (fork during preparation): a nested batch belongs
    to the process that started preparing it. A fork while the nested batch consumes
    its entries (simulated by a new process id) leaves the child a batch that serves
    it none of the outer batch's outcomes: the child hashes the entries again."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")[:2]
    alone = [e.content_hash() for e in entries]
    real_scan = spiraldb_entries.scan_keys
    parent = os.getpid()

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic transient failure")

    def forking(chosen: list[SpiralDBEntry]) -> Iterator[SpiralDBEntry]:
        monkeypatch.setattr(spiraldb_entries.os, "getpid", lambda: parent + 1)
        yield from chosen

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    with SpiralDBEntry.prefetched(entries):
        monkeypatch.setattr(spiraldb_entries, "scan_keys", real_scan)
        with SpiralDBEntry.prefetched(forking(list(reversed(entries)))):
            assert [e.content_hash() for e in entries] == alone
        monkeypatch.setattr(spiraldb_entries.os, "getpid", lambda: parent)
        with pytest.raises(ValueError, match="synthetic transient failure"):
            entries[0].content_hash()


class _CountingEvents(_Events):
    """``_Events`` that also records the node-end reports, by node label."""

    def __init__(self) -> None:
        super().__init__()
        self.node_ends: list[str] = []

    def on_node_end(self, node: str, *args: Any, **kwargs: Any) -> None:
        self.node_ends.append(node)
        self.events.append(f"node_end {node} -")

    def ends_last(self, node: str) -> bool:
        """Whether ``node`` ended once, after every row event at it."""
        at = [e for e in self.events if e.split(" ")[1] == node]
        return self.node_ends.count(node) == 1 and at[-1] == f"node_end {node} -"


@pytest.mark.parametrize("failure", ["function", "missing_input"])
@pytest.mark.parametrize(
    "hash_fails", [True, False], ids=["hash_fails", "hash_succeeds"]
)
def test_a_waiting_failed_row_crashes_when_a_held_result_cannot_be_hashed(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    hash_fails: bool,
) -> None:
    """A waiting failed row crashes once before the node ends."""
    from orcapod import PipelineJob
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    second_input = (
        _missing_reference(entries[1]) if failure == "missing_input" else entries[1]
    )
    function_error = ValueError("synthetic function failure")

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    @function_pod(output_keys="ref_out")
    def pick(slot: int, ref_in: SpiralDBEntry) -> SpiralDBEntry:
        if slot == 1:
            raise function_error
        if hash_fails:
            monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
        return entries[2]

    rows: Any = [
        {"id": 0, "slot": 0, "ref_in": entries[0]},
        {"id": 1, "slot": 1, "ref_in": second_input},
    ]
    job = PipelineJob(name="held", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        source = DictSource(
            rows, tag_columns=["id"], tag_only_columns=True, source_id="refs"
        )
        pick.pod(source, label="pick")

    class CrashEvents(_CountingEvents):
        def __init__(self) -> None:
            super().__init__()
            self.errors: list[Exception] = []

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Exception) -> None:
            self.__getattr__("on_data_crash")(node, tag, data, exc)
            if node == "pick":
                self.errors.append(exc)

    events = CrashEvents()
    if hash_fails:
        with pytest.raises(RuntimeError, match="synthetic scan failure") as raised:
            _run_observed(job, "sync", "continue", events)
        assert events.errors[0] is raised.value
    else:
        _run_observed(job, "sync", "continue", events)

    assert [event for event in events.events if event.split()[1] == "pick"] == [
        "data_start pick 0",
        "data_start pick 1",
        "data_crash pick 0" if hash_fails else "data_end pick 0",
        "data_crash pick 1",
        "node_end pick -",
    ]
    if failure == "function":
        assert events.errors[-1] is function_error
    else:
        assert isinstance(events.errors[-1], SpiralDBEntryMissingError)


@pytest.mark.parametrize("failure", ["function", "missing_input"])
def test_a_sync_crash_observer_cannot_discard_prior_held_rows(
    stored: dict[str, Any], tmp_path: Path, failure: str
) -> None:
    """Under continue, finish the preceding row before reporting either failure."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    inputs = list(entries)
    if failure == "missing_input":
        inputs[1] = _missing_reference(entries[1])
    calls: list[int] = []

    @function_pod(output_keys="ref")
    def pick(slot: int, ref_in: SpiralDBEntry) -> SpiralDBEntry:
        calls.append(slot)
        if slot == 1:
            raise ValueError("synthetic function failure")
        return ref_in

    class FailsOnCrash(_CountingEvents):
        """Raise after recording the row's crash."""

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Any) -> None:
            self.__getattr__("on_data_crash")(node, tag, data, exc)
            if node == "pick":
                raise RuntimeError("synthetic crash observer failure")

    rows: Any = [
        {"id": i, "slot": i, "ref_in": entry} for i, entry in enumerate(inputs)
    ]
    root = tmp_path / "db"
    job = PipelineJob(name="held", database=DeltaTableDatabase(root))
    with job:
        source = DictSource(
            rows, tag_columns=["id"], tag_only_columns=True, source_id="refs"
        )
        pick.pod(source, label="pick")
    events = FailsOnCrash()
    with pytest.raises(RuntimeError, match="synthetic crash observer failure"):
        _run_observed(job, "sync", "continue", events)

    assert calls == ([0, 1] if failure == "function" else [0])
    terminal = [
        e for e in events.events if e.startswith(("data_end pick", "data_crash pick"))
    ]
    assert terminal == ["data_end pick 0", "data_crash pick 1"]
    reopened = DeltaTableDatabase(root)
    [path] = [
        p
        for p in reopened.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    written = reopened.get_all_records(path)
    assert written is not None
    assert _values(written, "id") == [0]


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_fail_fast_keeps_a_missing_input_error_when_the_crash_observer_raises(
    stored: dict[str, Any], tmp_path: Path, orchestrator: str
) -> None:
    """A scalar-output node reports its end and raises the missing input error."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("size",))
    def size(vector: SpiralDBEntry) -> int:
        return len(vector.key)

    class FailingObserver(_CountingEvents):
        """Record the crash and node end before raising from their callbacks."""

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Any) -> None:
            self.__getattr__("on_data_crash")(node, tag, data, exc)
            if node == "size":
                raise RuntimeError("synthetic crash observer failure")

        def on_node_end(self, node: str, *args: Any, **kwargs: Any) -> None:
            super().on_node_end(node, *args, **kwargs)
            if node == "size":
                raise RuntimeError("synthetic node-end observer failure")

    job = PipelineJob(
        name="missing_input", database=DeltaTableDatabase(tmp_path / "db")
    )
    with job:
        size.pod(_source_with_a_missing_entry(), label="size")

    events = FailingObserver()
    with pytest.raises(Exception) as raised:
        _run_observed(job, orchestrator, "fail_fast", events)

    chain = _error_chain(raised.value)
    assert any(isinstance(error, SpiralDBEntryMissingError) for error in chain), chain
    assert all("synthetic crash observer failure" not in str(error) for error in chain)
    notes = [note for error in chain for note in getattr(error, "__notes__", [])]
    assert any("synthetic crash observer failure" in note for note in notes)
    assert any("synthetic node-end observer failure" in note for note in notes)
    assert events.terminal("size")["1"] == ["data_crash"]
    assert events.ends_last("size")


@pytest.mark.parametrize(
    ("orchestrator", "fetching_output"),
    [("sync", False), ("sync", True), ("async", True)],
    ids=["sync-scalar", "sync-reference", "async-reference"],
)
def test_fail_fast_reports_missing_input_once_when_start_observer_interrupts(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    orchestrator: str,
    fetching_output: bool,
) -> None:
    """Preserve the known missing error and crash-report its row exactly once."""
    from orcapod import PipelineJob
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase

    missing: list[SpiralDBEntryMissingError] = []
    starts: list[int] = []
    ends: list[int] = []
    crashes: list[tuple[int, BaseException]] = []
    compute = FunctionJobNode._instance_id_or_missing  # pyright: ignore[reportPrivateUsage]

    class ObserverInterrupt(BaseException):
        """Interrupt the start callback for the row whose input is missing."""

    def lookup(
        self: FunctionJobNode, tag: Any, data: Any
    ) -> bytes | SpiralDBEntryMissingError:
        """Capture the exact error from the encoded source's instance lookup."""
        outcome = compute(self, tag, data)
        if self.label == "target" and isinstance(outcome, SpiralDBEntryMissingError):
            missing.append(outcome)
        return outcome

    class Observer(_Events):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            """Interrupt after counting the missing row's start."""
            if node == "target":
                row_id = tag.as_dict()["id"]
                starts.append(row_id)
                if row_id == 1:
                    raise ObserverInterrupt("missing-input start observer interrupted")

        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Capture the valid row's terminal callback."""
            if node == "target":
                ends.append(tag.as_dict()["id"])

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Any) -> None:
            """Capture the missing row's terminal callback and error identity."""
            if node == "target":
                crashes.append((tag.as_dict()["id"], exc))

    @function_pod(output_keys="result")
    def scalar(vector: SpiralDBEntry) -> int:
        """Produce an ordinary scalar output for a valid reference."""
        return len(vector.key)

    @function_pod(output_keys="result")
    def reference(vector: SpiralDBEntry) -> SpiralDBEntry:
        """Return a reference so output hashing takes the fetching path."""
        return vector

    job = PipelineJob(
        name="missing-input-start", database=DeltaTableDatabase(tmp_path / "db")
    )
    with job:
        pod = reference if fetching_output else scalar
        pod.pod(_source_with_a_missing_entry(), label="target")

    monkeypatch.setattr(FunctionJobNode, "_instance_id_or_missing", lookup)
    with pytest.raises(BaseException) as raised:
        _run_observed(job, orchestrator, "fail_fast", Observer())
    (original,) = missing
    assert starts.count(1) == 1
    if orchestrator == "sync":
        assert starts == [0, 1]
    (reported_error,) = [error for row, error in crashes if row == 1]
    assert reported_error is original
    assert 1 not in ends
    terminal_rows = [*ends, *(row for row, _ in crashes)]
    assert len(set(terminal_rows)) == len(terminal_rows)
    assert raised.value is original
    assert any("start observer interrupted" in note for note in original.__notes__)


class _InterruptedPlaceholderLookup(BaseException):
    """An interruption other than asyncio cancellation during a result lookup."""


@pytest.mark.parametrize("error_type", [RuntimeError, _InterruptedPlaceholderLookup])
def test_async_placeholder_lookup_failure_reports_terminal_callback(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    error_type: type[BaseException],
) -> None:
    """Close a started placeholder row even if its lookup is interrupted."""
    from orcapod.core.datagrams.tag_data import EmptyData
    from orcapod.core.nodes.function_node import FunctionJobNode

    calls: list[int] = []
    lookups: list[int] = []
    entries = _entries(_table(_source()), "vector")[:1]
    job = _picking_job(tmp_path, entries, calls)
    execute = FunctionJobNode.async_execute
    original = error_type("placeholder result lookup interrupted")

    async def with_placeholder(
        node: FunctionJobNode, source: Any, output: Any, **kwargs: Any
    ) -> None:
        """Feed an ephemeral placeholder to the fetch-backed function node."""

        async def placeholder():
            """Replace the input payload with its cached content hash."""
            async for tag, data in source:
                yield tag, EmptyData(cached_content_hash=data.content_hash())

        # Placeholder routing only uses the input channel's async iterator.
        upstream: Any = placeholder() if node.label == "pick" else source
        await execute(node, upstream, output, **kwargs)

    def fail_lookup(
        node: FunctionJobNode, tag: Any, data: Any, instance_id: bytes
    ) -> None:
        """Raise the original error after the placeholder's start callback."""
        assert node.label == "pick" and isinstance(data, EmptyData)
        lookups.append(tag.as_dict()["id"])
        raise original

    monkeypatch.setattr(FunctionJobNode, "async_execute", with_placeholder)
    monkeypatch.setattr(FunctionJobNode, "_empty_data_cache_hit", fail_lookup)
    settled: list[Exception] = []

    class Observer(_CountingEvents):
        def on_data_crash(
            self, node: str, tag: Any, data: Any, error: Exception
        ) -> None:
            """Classify the observer error using its declared Exception type."""
            self.__getattr__("on_data_crash")(node, tag, data, error)
            if node == "pick":
                try:
                    raise error
                except Exception as notification:
                    settled.append(notification)

    events = Observer()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "async", "fail_fast", events)
    assert any(error is original for error in _error_chain(raised.value))
    assert calls == [] and lookups == [0]
    assert [e for e in events.events if e.startswith("data_start pick ")] == [
        "data_start pick 0"
    ]
    assert events.terminal("pick") == {"0": ["data_crash"]}
    assert events.ends_last("pick")
    (notification,) = settled
    if isinstance(original, Exception):
        assert notification is original
    else:
        assert notification.__cause__ is original


def test_fail_fast_reports_the_first_missing_input_entry_not_a_later_error(
    stored: dict[str, Any], tmp_path: Path
):
    """CodeRabbit on b271b70 (function_node.py:2806): under ``fail_fast`` a sync run
    stops hashing its inputs at the first row whose entry is missing, so that row's
    failure is the one reported and raised; a later row whose hash would raise
    another error is never hashed. Three rows, the missing one in the middle."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("size",))
    def size(vector: SpiralDBEntry) -> int:
        return len(vector.key)

    source = _source_with_a_missing_entry()
    job = PipelineJob(name="first", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        size.pod(source, label="size")
    node: Any = job.nodes["size"]
    real = node._compute_instance_id
    hashed: list[int] = []

    def hash_or_fail_later(tag: Any, data: Any) -> bytes:
        hashed.append(tag.as_dict()["id"])
        if tag.as_dict()["id"] == 2:
            raise ValueError("synthetic later hash failure")
        return real(tag, data)

    node._compute_instance_id = hash_or_fail_later  # the run's per-row path
    events = _Events()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(BaseException) as raised:
            node.execute(source, observer=events, error_policy="fail_fast")
    chain = _error_chain(raised.value)
    assert any(isinstance(e, SpiralDBEntryMissingError) for e in chain)
    assert not any("synthetic later hash failure" in str(e) for e in chain)
    assert hashed == [0, 1]
    assert events.terminal("size") == {"0": ["data_end"], "1": ["data_crash"]}


def test_a_fatal_row_error_during_a_failing_batch_ends_the_node_once(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on b271b70 (function_node.py:3100): when a row's database write
    fails while a held row's result cannot be hashed (a failing scan), both rows are
    reported as crashed, the database error is the one raised, and the node's end is
    reported once."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.errors import OrcapodDatabaseError

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)
    real = FunctionJobNode._process_data_internal  # pyright: ignore[reportPrivateUsage]

    def failing_second(self: Any, tag: Any, data: Any, **kwargs: Any) -> Any:
        if tag.as_dict()["id"] == 1:
            raise OrcapodDatabaseError("synthetic write failure")
        return real(self, tag, data, **kwargs)

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(FunctionJobNode, "_process_data_internal", failing_second)
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    events = _CountingEvents()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "sync", "continue", events)
    chain = _error_chain(raised.value)
    assert isinstance(chain[0], OrcapodDatabaseError)
    notes = "\n".join(getattr(chain[0], "__notes__", []))
    assert "synthetic scan failure" in notes
    assert events.terminal("pick") == {"0": ["data_crash"], "1": ["data_crash"]}
    assert events.ends_last("pick")


def test_a_sync_batch_is_bounded_by_its_held_rows(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on b271b70 (function_node.py:3172): the rows a sync run holds
    before their results are hashed are bounded by ``_PREFETCH_ROWS`` counting every
    held row, so repeats of one computed input (cache hits that add no record) end
    in batches of that size, not all at the end of the input."""
    from orcapod.core.nodes import function_node
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    monkeypatch.setattr(function_node, "_PREFETCH_ROWS", 2)
    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1]], calls)
    node = job.nodes["pick"]
    repeated = ArrowTableStream(
        pa.table({"id": [0, 0, 1, 1, 0], "slot": [0, 0, 1, 1, 0], "count": [0] * 5}),
        tag_columns=["id"],
    )
    events = _Events()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _ = node.execute(repeated, observer=events, error_policy="continue")  # pyright: ignore[reportArgumentType]
    kinds = [event.split(" ")[0] for event in events.events]
    assert kinds == [
        "data_start",
        "data_start",
        "data_end",
        "data_end",
        "data_start",
        "data_start",
        "data_end",
        "data_end",
        "data_start",
        "data_end",
    ]
    assert sorted(calls) == [0, 1]


def test_an_async_record_write_failure_keeps_the_rows_end_event(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Keep the completed row's end event and propagate a later record write error."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.errors import OrcapodDatabaseError

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)
    real = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

    def failing_second(self: Any, tag: Any, *args: Any, **kwargs: Any) -> Any:
        if tag.as_dict()["id"] == 1:
            raise OrcapodDatabaseError("synthetic record failure")
        return real(self, tag, *args, **kwargs)

    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", failing_second)
    events = _Events()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "async", "continue", events)
    assert any("synthetic record failure" in str(e) for e in _error_chain(raised.value))
    assert events.terminal("pick").get("1") == ["data_end"]


@pytest.mark.parametrize("failure", ["record", "record_validation", "hash"])
def test_an_async_held_rows_terminal_event_uses_its_reported_input(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
):
    """Report the projected input for both hash crashes and ends before record writes."""
    from orcapod import PipelineJob
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase
    from orcapod.errors import InputValidationError, OrcapodDatabaseError
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    returned = [entries[0], entries[1], entries[2]]
    if failure == "hash":
        returned[1] = _missing_reference(entries[0])
    rows: Any = [
        {"id": i, "group": f"g{i % 2}", "batch": i // 2, "slot": i, "count": i}
        for i in range(3)
    ]
    source = DictSource(rows, tag_columns=["id", "group", "batch"])

    @function_pod(output_keys=("ref", "count"))
    def pick(slot: int, count: int) -> tuple[SpiralDBEntry, int]:
        return returned[slot], count

    job = PipelineJob(name="seen", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        pick.pod(source, label="pick")
    error_type = (
        InputValidationError if failure == "record_validation" else OrcapodDatabaseError
    )
    if failure != "hash":
        real = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

        def failing_second(self: Any, tag: Any, *args: Any, **kwargs: Any) -> Any:
            if tag.as_dict()["id"] == 1:
                raise error_type("synthetic record failure")
            return real(self, tag, *args, **kwargs)

        monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", failing_second)
    seen: dict[str, dict[str, Any]] = {}

    class Seen(_Events):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            if node == "pick" and tag.as_dict()["id"] == 1:
                seen["start"] = data.as_dict()

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Any) -> None:
            if node == "pick" and tag.as_dict()["id"] == 1:
                seen["crash"] = data.as_dict()

        def on_data_end(
            self, node: str, tag: Any, data: Any, *args: Any, **kwargs: Any
        ) -> None:
            """Capture the projected function input passed to the row's end."""
            if node == "pick" and tag.as_dict()["id"] == 1:
                seen["end"] = data.as_dict()

    if failure != "hash":
        with pytest.raises(BaseException) as raised:
            _run_observed(job, "async", "continue", Seen())
        assert any(
            isinstance(e, error_type) and "synthetic record failure" in str(e)
            for e in _error_chain(raised.value)
        )
    else:
        summary = _run_observed(job, "async", "continue", Seen())
        assert summary.nodes["pick"].failed == 1
    assert seen["start"] == {"slot": 1, "count": 1}
    assert seen == {
        "start": seen["start"],
        ("crash" if failure == "hash" else "end"): seen["start"],
    }


def test_a_hash_that_aborts_a_sync_batch_ends_every_row_held_behind_it(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 9905e20 (function_node.py:3149): under ``continue``, when a held
    result's hash raises another error than a missing entry, the run stops and every
    row started and held behind it is reported as crashed with that error, before
    the node's end, reported once. Three held rows."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    events = _CountingEvents()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "sync", "continue", events)
    assert any("synthetic scan failure" in str(e) for e in _error_chain(raised.value))
    assert sorted(calls) == [0, 1, 2]
    assert events.terminal("pick") == {
        "0": ["data_crash"],
        "1": ["data_crash"],
        "2": ["data_crash"],
    }
    assert events.ends_last("pick")


@pytest.mark.parametrize("callback", ["on_data_start", "create_data_logger"])
def test_a_sync_observer_failure_finishes_earlier_held_rows(
    stored: dict[str, Any], tmp_path: Path, callback: str
) -> None:
    """An observer failure on the next input leaves earlier results loadable."""
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    failure = RuntimeError("synthetic observer failure")

    class FailingObserver(_CountingEvents):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            self.__getattr__("on_data_start")(node, tag, data)
            if (
                callback == "on_data_start"
                and node == "pick"
                and tag.as_dict()["id"] == 1
            ):
                raise failure

        def create_data_logger(self, *args: Any) -> None:
            if callback == "create_data_logger" and args[0].as_dict()["id"] == 1:
                raise failure

    events = FailingObserver()
    with pytest.raises(RuntimeError, match="synthetic observer failure") as raised:
        _run_observed(job, "sync", "continue", events)
    assert raised.value is failure
    assert calls == [0]
    assert events.terminal("pick") == {"0": ["data_end"], "1": ["data_crash"]}
    assert events.ends_last("pick")

    reopened = DeltaTableDatabase(tmp_path / "db")
    [path] = [
        p
        for p in reopened.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    written = reopened.get_all_records(path)
    assert written is not None
    assert _values(written, "id") == [0]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        job.run(load_only=True)
    remaining = job.nodes["pick"].as_table()
    assert _values(remaining, "id") == [0]
    assert _entries(remaining, "ref") == [entries[0]]
    assert calls == [0]


@pytest.mark.parametrize("start_fails", [False, True], ids=["normal", "after_callback"])
def test_a_sync_prefetch_setup_failure_aborts_unreported_held_rows(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    start_fails: bool,
) -> None:
    """A prefetch setup failure closes held rows even during observer recovery."""
    from orcapod.core.nodes import function_node

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    original = RuntimeError("synthetic start failure")
    prefetch_error = RuntimeError("synthetic prefetch setup failure")
    real_prefetch = function_node.prefetched_rows

    @contextlib.contextmanager
    def fail_output_prefetch(rows: Any, *args: Any) -> Iterator[None]:
        if rows and "ref" in rows[0]:
            raise prefetch_error
        with real_prefetch(rows, *args):
            yield

    monkeypatch.setattr(function_node, "prefetched_rows", fail_output_prefetch)

    class FailingObserver(_CountingEvents):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            self.__getattr__("on_data_start")(node, tag, data)
            if start_fails and node == "pick" and tag.as_dict()["id"] == 1:
                raise original

    events = FailingObserver()
    with pytest.raises(RuntimeError, match="synthetic .* failure") as raised:
        _run_observed(job, "sync", "continue", events)
    assert raised.value is (original if start_fails else prefetch_error)
    assert calls == ([0] if start_fails else [0, 1, 2])
    assert events.terminal("pick") == {
        str(slot): ["data_crash"] for slot in ([0, 1] if start_fails else calls)
    }
    assert events.ends_last("pick")
    if start_fails:
        assert any(
            "synthetic prefetch setup failure" in note for note in original.__notes__
        )


@pytest.mark.parametrize("end_fails", [False, True], ids=["normal", "with_callback"])
def test_a_sync_prefetch_teardown_failure_preserves_terminal_reports(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    end_fails: bool,
) -> None:
    """End the node once and keep any earlier failure while releasing the batch."""
    from orcapod.core.nodes import function_node

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    original = RuntimeError("synthetic end failure")
    prefetch_error = RuntimeError("synthetic prefetch teardown failure")
    real_prefetch = function_node.prefetched_rows

    @contextlib.contextmanager
    def fail_output_teardown(rows: Any, *args: Any) -> Iterator[None]:
        with real_prefetch(rows, *args):
            try:
                yield
            finally:
                if rows and "ref" in rows[0]:
                    raise prefetch_error

    monkeypatch.setattr(function_node, "prefetched_rows", fail_output_teardown)

    class FailingObserver(_CountingEvents):
        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            self.__getattr__("on_data_end")(node, tag, *args, **kwargs)
            if end_fails and node == "pick" and tag.as_dict()["id"] == 0:
                raise original

    events = FailingObserver()
    with pytest.raises(RuntimeError, match="synthetic .* failure") as raised:
        _run_observed(job, "sync", "continue", events)
    assert raised.value is (original if end_fails else prefetch_error)
    assert calls == [0, 1, 2]
    tail_event = "data_crash" if end_fails else "data_end"
    assert events.terminal("pick") == {
        "0": ["data_end"],
        "1": [tail_event],
        "2": [tail_event],
    }
    assert events.ends_last("pick")


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_recovery_prefetch_teardown_keeps_error_and_terminal_reports(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    orchestrator: str,
) -> None:
    """Report all held rows even when the recovery prefetch cannot close."""
    from orcapod.core.nodes import function_node

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    operations: list[str] = []
    job = _picking_job(tmp_path, entries, calls)
    original = RuntimeError("initial output prefetch setup failed")
    secondary = RuntimeError("recovery prefetch teardown failed")
    real_prefetch = function_node.prefetched_rows

    @contextlib.contextmanager
    def fail_prefetch(rows: Any, *args: Any) -> Iterator[None]:
        """Fail the first output prefetch on entry and the recovery one on exit."""
        is_output = bool(rows and "ref" in rows[0])
        if is_output:
            operations.append("enter")
            if len(operations) == 1:
                raise original
        with real_prefetch(rows, *args):
            yield
        if is_output:
            operations.append("exit")
            raise secondary

    async def grouped(reader: Any, first: Any) -> list[Any]:
        """Put all three results into the failing async output batch."""
        return [first, await reader.receive(), await reader.receive()]

    class Observer(_CountingEvents):
        def on_data_crash(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Track terminal reports on the same timeline as recovery teardown."""
            self.__getattr__("on_data_crash")(node, tag, *args, **kwargs)
            if node == "pick":
                operations.append("crash")

    monkeypatch.setattr(function_node, "prefetched_rows", fail_prefetch)
    if orchestrator == "async":
        monkeypatch.setattr(function_node, "_with_waiting_rows", grouped)
    events = Observer()
    with pytest.raises(RuntimeError) as raised:
        _run_observed(job, orchestrator, "continue", events)
    assert sorted(calls) == [0, 1, 2]
    assert operations == ["enter", "enter", "exit", "crash", "crash", "crash"]
    assert raised.value is original
    assert any(str(secondary) in note for note in original.__notes__)
    assert events.terminal("pick") == {str(row): ["data_crash"] for row in calls}
    assert events.ends_last("pick")


@pytest.mark.parametrize("callback", ["on_data_end", "on_data_crash"])
def test_a_sync_observer_failure_ends_the_held_tail(
    stored: dict[str, Any], tmp_path: Path, callback: str
) -> None:
    """Report each held row once and keep computed records after an end failure."""
    from orcapod.databases import DeltaTableDatabase

    entries = _entries(_table(_source()), "vector")
    if callback == "on_data_crash":
        entries[0] = _missing_reference(entries[0])
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    failure = RuntimeError("synthetic row observer failure")

    class FailingObserver(_CountingEvents):
        """Record the callback before raising for the first row."""

        def __getattr__(self, name: str) -> Any:
            record = super().__getattr__(name)
            if name != callback:
                return record

            def fail_first(node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
                record(node, tag, *args, **kwargs)
                if node == "pick" and tag.as_dict()["id"] == 0:
                    raise failure

            return fail_first

    events = FailingObserver()
    with pytest.raises(RuntimeError, match="synthetic row observer failure") as raised:
        _run_observed(job, "sync", "continue", events)
    assert raised.value is failure
    assert calls == [0, 1, 2]
    assert events.terminal("pick") == {
        "0": [callback.removeprefix("on_")],
        "1": ["data_crash"],
        "2": ["data_crash"],
    }
    assert events.ends_last("pick")
    if callback == "on_data_end":
        # Reopen the store so only committed records can satisfy the assertion.
        store = DeltaTableDatabase(tmp_path / "db")
        (path,) = [
            path
            for path in store.list_table_paths()
            if path[1] == "pick" and path[-1].startswith("pdb")
        ]
        table = store.get_all_records(path)
        assert table is not None
        assert sorted(_values(table, "id")) == [0, 1, 2]


@pytest.mark.parametrize(
    ("orchestrator", "failing_hook"),
    [
        ("sync", "crash"),
        ("sync", "node_end"),
        ("sync", "none"),
        ("async", "crash"),
        ("async", "node_end"),
        ("async", "none"),
        ("async", "queued"),
        ("async", "queued-new"),
    ],
)
def test_record_write_failure_recovery_reuses_fetched_output_hashes(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    orchestrator: str,
    failing_hook: str,
) -> None:
    """Recover valid siblings with the batch digests when the service goes offline."""
    import asyncio
    from collections.abc import Sequence

    from orcapod.channels import _ChannelWriter  # pyright: ignore[reportPrivateUsage]
    from orcapod.core.nodes import function_node
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.errors import OrcapodDatabaseWriteError

    table = _table(_source())
    entries = _entries(table, "vector")
    queued = failing_hook in {"queued", "queued-new"}
    if queued:
        entries.append(
            entries[1] if failing_hook == "queued" else _entries(table, "embeddings")[1]
        )
    row_ids = list(range(len(entries)))
    calls: list[int] = []
    writes: list[int] = []
    ends: list[int] = []
    crashes: list[int] = []
    node_ends: list[str] = []
    sends: list[int] = []
    hashes: dict[int, ContentHash] = {}
    fetches: list[int] = []
    pod_config = None
    if queued:
        # Exercise a single-CPU default. The reversed sends need every row in flight.
        monkeypatch.setattr(
            os,
            "process_cpu_count" if hasattr(os, "process_cpu_count") else "cpu_count",
            lambda: 1,
        )
        pod_config = PodConfig(max_concurrency=len(row_ids))
    job = _picking_job(tmp_path, entries, calls, pod_config=pod_config)
    original = OrcapodDatabaseWriteError(("pipeline-records",))
    unavailable = False
    asynchronous = orchestrator == "async"
    crash_row = 1 if asynchronous else 0
    fetch = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

    def fetch_entries(
        batch: Sequence[SpiralDBEntry], *args: Any, **kwargs: Any
    ) -> None:
        """Count grouped and individual fetches, then fail once the service is down."""
        fetches.append(len(batch))
        if unavailable:
            raise RuntimeError("entry service unavailable after prefetch")
        fetch(batch, *args, **kwargs)

    def record(self: FunctionJobNode, tag: Any, *args: Any, **kwargs: Any) -> None:
        """Fail the first pipeline write and track submissions for the siblings."""
        nonlocal unavailable
        if self.label == "pick":
            row = tag.as_dict()["id"]
            writes.append(row)
            hashes[row] = kwargs["output_data_hash"]
            if row == 0:
                if failing_hook == "queued-new":
                    # The unread reference must be unavailable when recovery starts.
                    unavailable = True
                raise original
        add_record(self, tag, *args, **kwargs)

    class Observer(_Events):
        """Bring the entry service down during the selected cleanup callback."""

        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Track the async end callback before the first failed record."""
            if node == "pick":
                ends.append(tag.as_dict()["id"])

        def on_data_crash(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Fail cleanup for the first row while tracking every crash report."""
            nonlocal unavailable
            if node == "pick":
                row = tag.as_dict()["id"]
                crashes.append(row)
                if (failing_hook == "crash" or queued) and row == crash_row:
                    unavailable = True
                    raise RuntimeError("cleanup crash observer failed")

        def on_node_end(self, node: str, *args: Any, **kwargs: Any) -> None:
            """Optionally fail after the async node has reported the crashes."""
            nonlocal unavailable
            if node == "pick":
                node_ends.append(node)
                if failing_hook == "node_end":
                    unavailable = True
                    raise RuntimeError("cleanup node-end observer failed")

    if asynchronous:
        result_arrived = [asyncio.Event() for _ in row_ids]
        batch_selected = asyncio.Event()
        result_writer: _ChannelWriter[_ChannelRow] | None = None
        execute = FunctionJobNode.async_execute

        class TraceWriter:
            """Capture each send attempt by the producer."""

            def __init__(self, writer: Any) -> None:
                self.writer = writer

            async def send(self, item: Any) -> None:
                """Track the send before invoking the real channel."""
                sends.append(item[0].as_dict()["id"])
                await self.writer.send(item)

            async def close(self) -> None:
                """Close the actual output channel."""
                await self.writer.close()

        async def trace_output(
            self: FunctionJobNode, inputs: Any, output: Any, **kwargs: Any
        ) -> None:
            """Wrap the async producer's output."""
            await execute(self, inputs, TraceWriter(output), **kwargs)

        send = _ChannelWriter.send

        async def reverse_results(self: _ChannelWriter[_ChannelRow], item: Any) -> None:
            """Publish results in reverse input order and keep their channel open."""
            nonlocal result_writer
            if isinstance(item, tuple) and len(item) == 2:
                tag, data = item
                if "ref" in data:
                    result_writer = self
                    row = tag.as_dict()["id"]
                    if row < row_ids[-1]:
                        await asyncio.wait_for(
                            result_arrived[row + 1].wait(), timeout=5
                        )
                    await send(self, item)
                    result_arrived[row].set()
                    if row == 0:
                        await asyncio.wait_for(batch_selected.wait(), timeout=5)
                    return
            await send(self, item)

        async def grouped(
            reader: ReadableChannel[_ChannelRow], first: _ChannelRow
        ) -> list[_ChannelRow]:
            """Hash rows zero to two first, leaving the fourth result for recovery."""
            batch = [first, *[await reader.receive() for _ in row_ids[1:]]]
            if queued:
                assert [tag.as_dict()["id"] for tag, _ in batch] == [3, 2, 1, 0]
            batch.sort(key=lambda row: cast(int, row[0].as_dict()["id"]))
            if queued:
                # Put the completed fourth result back in the real channel so
                # recovery sees it queued outside the initial hash batch.
                assert result_writer is not None
                await send(result_writer, batch.pop())
                batch_selected.set()
            return batch

        if queued:
            monkeypatch.setattr(_ChannelWriter, "send", reverse_results)
        monkeypatch.setattr(FunctionJobNode, "async_execute", trace_output)
        monkeypatch.setattr(function_node, "_with_waiting_rows", grouped)

    # Unknown sign-in keeps the three digests only in the active prefetch.
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    monkeypatch.setattr(spiraldb_entries, "_fetch", fetch_entries)
    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    with pytest.raises(OrcapodDatabaseWriteError) as raised:
        _run_observed(job, orchestrator, "continue", Observer())
    assert raised.value is original
    assert sorted(calls) == row_ids
    assert ends == ([0] if asynchronous else [])
    assert sorted(crashes) == row_ids[crash_row:]
    assert node_ends == ["pick"]
    assert sends == []

    # A fresh handle can see only the sibling records committed after recovery.
    store = DeltaTableDatabase(tmp_path / "db")
    paths = [
        path
        for path in store.list_table_paths()
        if path[1] == "pick" and path[-1].startswith("pdb")
    ]
    committed = [
        row
        for path in paths
        if (table := store.get_all_records(path)) is not None
        for row in _values(table, "id")
    ]
    expected_writes = row_ids[:-1] if failing_hook == "queued-new" else row_ids
    assert sorted(committed) == expected_writes[1:]
    assert sorted(writes) == expected_writes
    assert fetches == ([3, 1] if failing_hook == "queued-new" else [3])
    if failing_hook == "queued":
        # Row 3 shares the reference with row 1 but has a different scalar column.
        assert hashes[1] != hashes[3]


@pytest.mark.parametrize("failure_site", ["fatal-row", "final-commit"])
def test_sync_failure_keeps_retained_hashes_and_original_error(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_site: str,
) -> None:
    """Release submitted digests and preserve the commit error over an observer interrupt."""
    from collections.abc import Sequence

    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.errors import OrcapodDatabaseWriteError
    from orcapod.pipeline import SyncPipelineOrchestrator

    refs = _entries(_table(_source()), "vector")
    fatal_row = failure_site == "fatal-row"
    if fatal_row:
        refs = [refs[0], refs[1], refs[0], refs[2]]
    calls: list[int] = []
    reads: list[list[str]] = []
    node_ends: list[str] = []
    job = _picking_job(tmp_path, refs, calls)
    original = OrcapodDatabaseWriteError(("pipeline-records",))
    fetch = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    process = FunctionJobNode._process_data_internal  # pyright: ignore[reportPrivateUsage]
    commit = FunctionJobNode._commit_at_node_end  # pyright: ignore[reportPrivateUsage]

    class ObserverInterrupt(BaseException):
        """A non-Exception raised while reporting the failed commit."""

    def fetch_entries(
        batch: Sequence[SpiralDBEntry], *args: Any, **kwargs: Any
    ) -> None:
        """Track each fetch and the identities it submitted."""
        reads.append([entry.key for entry in batch])
        fetch(batch, *args, **kwargs)

    def fail_during_input(
        self: FunctionJobNode, tag: Any, data: Any, **kwargs: Any
    ) -> Any:
        """Stop the fourth row after a second batch has held the third result."""
        if self.label == "pick" and tag.as_dict()["id"] == 3:
            raise original
        return process(self, tag, data, **kwargs)

    def fail_during_commit(self: FunctionJobNode) -> None:
        """Fail the final commit after all three pipeline records are queued."""
        if self.label == "pick":
            raise original
        commit(self)

    class Observer(_Events):
        """Record each node-end callback and interrupt the failed commit report."""

        def on_node_end(self, node: str, *args: Any, **kwargs: Any) -> None:
            """Raise a secondary failure only in the final-commit scenario."""
            if node == "pick":
                node_ends.append(node)
                if not fatal_row:
                    raise ObserverInterrupt("commit observer interrupted")

    # An unknown sign-in prevents the shared cache from hiding a redundant fetch.
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    monkeypatch.setattr(spiraldb_entries, "_fetch", fetch_entries)
    if fatal_row:
        monkeypatch.setattr(
            FunctionJobNode, "_process_data_internal", fail_during_input
        )
    else:
        monkeypatch.setattr(FunctionJobNode, "_commit_at_node_end", fail_during_commit)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(BaseException) as raised:
            job.run(
                orchestrator=SyncPipelineOrchestrator(error_policy="continue"),
                observer=Observer(),
                commit_every_rows=2 if fatal_row else 10,
            )
    assert raised.value is original
    assert node_ends == ["pick"]
    assert calls == [0, 1, 2]
    if fatal_row:
        assert reads == [[refs[0].key, refs[1].key], [refs[0].key]]
    else:
        assert any("commit observer interrupted" in note for note in original.__notes__)
    store = DeltaTableDatabase(tmp_path / "db")
    committed = sorted(
        row
        for path in store.list_table_paths()
        if path[1] == "pick" and path[-1].startswith("pdb")
        if (table := store.get_all_records(path)) is not None
        for row in _values(table, "id")
    )
    assert committed == [0, 1, 2]


def test_async_cancellation_commits_only_submitted_pipeline_records(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancel a blocked producer after its first write and leave the held tail alone."""
    import asyncio
    from collections.abc import Sequence

    from orcapod.core.nodes import function_node
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.sources import spiraldb_entries
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    writes: list[int] = []
    sends: list[int] = []
    fetches: list[int] = []
    blocked = asyncio.Event()
    never = asyncio.Event()
    original = RuntimeError("sibling node failed")
    job = _picking_job(tmp_path, entries, calls)
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]
    fetch = spiraldb_entries._fetch  # pyright: ignore[reportPrivateUsage]
    execute = FunctionJobNode.async_execute

    @function_pod(output_keys="result")
    async def sibling(value: int) -> int:
        """Fail the job only after the producer has submitted its first record."""
        await asyncio.wait_for(blocked.wait(), timeout=5)
        raise original

    with job:
        sibling.pod(DictSource([{"value": 9}]), label="sibling")

    def fetch_entries(
        batch: Sequence[SpiralDBEntry], *args: Any, **kwargs: Any
    ) -> None:
        """Count all entry reads, including any attempted during cancellation."""
        fetches.append(len(batch))
        fetch(batch, *args, **kwargs)

    def record(self: FunctionJobNode, tag: Any, *args: Any, **kwargs: Any) -> None:
        """Track the producer's pipeline submissions."""
        if self.label == "pick":
            writes.append(tag.as_dict()["id"])
        add_record(self, tag, *args, **kwargs)

    class BlockedWriter:
        """Hold delivery until the sibling fails and cancels the producer."""

        def __init__(self, writer: Any) -> None:
            self.writer = writer

        async def send(self, item: Any) -> None:
            """Block the first producer send."""
            sends.append(item[0].as_dict()["id"])
            blocked.set()
            await never.wait()

        async def close(self) -> None:
            """Close the real writer when cancellation unwinds the producer."""
            await self.writer.close()

    async def block_pick_delivery(
        self: FunctionJobNode, inputs: Any, output: Any, **kwargs: Any
    ) -> None:
        """Block only the reference producer's output."""
        writer = BlockedWriter(output) if self.label == "pick" else output
        await execute(self, inputs, writer, **kwargs)

    async def grouped(reader: Any, first: Any) -> list[Any]:
        """Make all three computed outputs available to the record stage."""
        batch = [first, await reader.receive(), await reader.receive()]
        return sorted(batch, key=lambda row: row[0].as_dict()["id"])

    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    monkeypatch.setattr(spiraldb_entries, "_fetch", fetch_entries)
    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    monkeypatch.setattr(FunctionJobNode, "async_execute", block_pick_delivery)
    monkeypatch.setattr(function_node, "_with_waiting_rows", grouped)
    with pytest.raises(RuntimeError) as raised:
        _run_observed(job, "async", "fail_fast", _Events())
    assert raised.value is original
    assert sorted(calls) == [0, 1, 2]
    assert sends == writes == [0]
    assert fetches == [3]
    store = DeltaTableDatabase(tmp_path / "db")
    committed = [
        row
        for path in store.list_table_paths()
        if path[1] == "pick" and path[-1].startswith("pdb")
        if (table := store.get_all_records(path)) is not None
        for row in _values(table, "id")
    ]
    assert committed == [0]


def test_async_observer_cancellation_stops_the_bounded_output_producer(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail the run when the end observer cancels the only result-channel reader."""
    from orcapod.channels import Channel
    from orcapod.core.nodes import function_node
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import AsyncPipelineOrchestrator

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, entries * 4, calls)
    cancelled = asyncio.CancelledError("output observer cancelled")
    ends: list[int] = []

    def narrow_channel(*, buffer_size: int) -> Any:
        """Leave room for exactly one result when the recorder stops reading."""
        return Channel(buffer_size=1)

    async def take_first(reader: Any, first: Any) -> list[Any]:
        """Run the first end observer without draining waiting outputs."""
        return [first]

    class CancelsOutput(_Events):
        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Raise the same cancellation from the first output callback."""
            if node == "pick":
                ends.append(tag.as_dict()["id"])
                raise cancelled

    async def run() -> None:
        """Bound the run so an orphaned producer fails the test promptly."""
        await asyncio.wait_for(
            job.run_async(
                orchestrator=AsyncPipelineOrchestrator(error_policy="continue"),
                observer=CancelsOutput(),
            ),
            timeout=5,
        )

    monkeypatch.setattr(function_node, "Channel", narrow_channel)
    monkeypatch.setattr(function_node, "_with_waiting_rows", take_first)
    with pytest.raises(asyncio.CancelledError) as raised:
        asyncio.run(run())
    assert raised.value is cancelled
    assert len(ends) == 1
    assert calls
    store = DeltaTableDatabase(tmp_path / "db")
    assert not any(
        path[1] == "pick" and path[-1].startswith("pdb")
        for path in store.list_table_paths()
    )


async def _await_batch_observer_interruption(timeout: float = 10) -> None:
    """Keep a batch held until its observer interrupts the async run."""
    import asyncio

    try:
        await asyncio.wait_for(asyncio.Event().wait(), timeout=timeout)
    except TimeoutError:
        pytest.fail("Expected observer interruption did not cancel the held batch")


def test_a_missing_observer_interruption_has_a_bounded_wait() -> None:
    """Report a diagnostic when the expected observer interruption is skipped."""
    import asyncio

    with pytest.raises(pytest.fail.Exception, match="did not cancel the held batch"):
        asyncio.run(_await_batch_observer_interruption(timeout=0))


def test_sync_recovery_allows_observers_to_read_uncached_entries(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The recovery read restriction applies to the record, not the observer."""
    from orcapod.core.sources import spiraldb_entries

    entries = _entries(_table(_source()), "vector")
    monkeypatch.setattr(spiraldb_entries, "sign_in_scope", lambda: None)
    job = _picking_job(tmp_path, entries[:2], [])
    original = RuntimeError("next row start failed")
    observed: list[ContentHash] = []

    class Observer(_Events):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            """Interrupt the next input while the first result is held."""
            if node == "pick" and tag.as_dict()["id"] == 1:
                raise original

        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Hash an unrelated reference during the earlier row's end callback."""
            if node == "pick":
                observed.append(entries[2].content_hash())

    with pytest.raises(RuntimeError) as raised:
        _run_observed(job, "sync", "continue", Observer())
    assert raised.value is original
    assert observed == [entries[2].content_hash()]


def test_sync_input_observer_interrupt_reports_held_record_failure(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report a held row when its write fails during next-input recovery."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.errors import OrcapodDatabaseWriteError

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    original = KeyboardInterrupt("next row start interrupted")
    write_error = OrcapodDatabaseWriteError(("pipeline-records",))
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

    def record(self: FunctionJobNode, tag: Any, *args: Any, **kwargs: Any) -> None:
        """Fail the first sibling's write during interrupted batch finalization."""
        if self.label == "pick" and tag.as_dict()["id"] == 0:
            raise write_error
        add_record(self, tag, *args, **kwargs)

    class Observer(_CountingEvents):
        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            """Report the last row's start before interrupting the run."""
            self.__getattr__("on_data_start")(node, tag, data)
            if node == "pick" and tag.as_dict()["id"] == 2:
                raise original

    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    events = Observer()
    with pytest.raises(KeyboardInterrupt) as raised:
        _run_observed(job, "sync", "continue", events)
    assert raised.value is original
    assert calls == [0, 1]
    assert events.terminal("pick") == {
        "0": ["data_crash"],
        "1": ["data_end"],
        "2": ["data_crash"],
    }
    assert events.ends_last("pick")


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
@pytest.mark.parametrize("error_type", [RuntimeError, KeyboardInterrupt])
@pytest.mark.parametrize("callback", ["start", "logger", "end", "crash"])
def test_observer_failure_keeps_computed_batch_records(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    callback: str,
    error_type: type[BaseException],
    orchestrator: str,
) -> None:
    """Preserve settled siblings, callback counts, and the original observer error."""
    import asyncio
    from collections import Counter

    from orcapod.core.nodes import function_node
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase

    starts_next = callback in {"start", "logger"}
    entries = _entries(_table(_source()), "vector")
    if starts_next:
        entries = entries[:2]
    elif callback == "crash":
        entries[0] = _missing_reference(entries[0])
    calls: list[int] = []
    job = _picking_job(tmp_path, entries, calls)
    original = error_type("batch observer failed")
    observed: list[tuple[str, int]] = []
    submitted: list[int] = []
    sent: list[int] = []
    expected = (
        [0]
        if starts_next
        else [1, 2]
        if callback == "crash" or orchestrator == "async"
        else [0, 1, 2]
    )
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

    def record(self: FunctionJobNode, tag: Any, *args: Any, **kwargs: Any) -> None:
        """Track each pipeline submission independently of Delta deduplication."""
        add_record(self, tag, *args, **kwargs)
        if self.label == "pick":
            submitted.append(tag.as_dict()["id"])

    class Observer(_Events):
        """Fail on the first terminal callback or on the next input's setup."""

        def check(self, name: str, tag: Any) -> None:
            """Track individual callbacks, including the one that raises."""
            row = tag.as_dict()["id"]
            observed.append((name, row))
            if name == callback and row == int(starts_next):
                raise original

        def on_data_start(self, node: str, tag: Any, data: Any) -> None:
            """Report the start of a row."""
            if node == "pick":
                self.check("start", tag)

        def create_data_logger(self, *args: Any) -> None:
            """Check the logger callback for the test node's tagged inputs."""
            tag = args[0]
            if "id" in tag.as_dict():
                self.check("logger", tag)

        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Report successful output hashing."""
            if node == "pick":
                self.check("end", tag)

        def on_data_crash(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            """Report a failed result or a sibling abandoned by the batch."""
            if node == "pick":
                self.check("crash", tag)

    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    if orchestrator == "async":
        held = asyncio.Event()
        execute = FunctionJobNode.async_execute

        class GatedInput:
            """Wait until the first result is held before exposing the next input."""

            def __init__(self, source: Any) -> None:
                self.source = source

            async def __aiter__(self):
                """Pass through both rows with the batch gate between them."""
                async for row in self.source:
                    if row[0].as_dict()["id"] == 1:
                        await held.wait()
                    yield row

        class TraceWriter:
            """Track outgoing rows before forwarding them to the real channel."""

            def __init__(self, writer: Any) -> None:
                self.writer = writer

            async def send(self, item: Any) -> None:
                """Record producer sends even when no consumer has resumed."""
                sent.append(item[0].as_dict()["id"])
                await self.writer.send(item)

            async def close(self) -> None:
                """Forward closure to the real channel."""
                await self.writer.close()

        async def gate_input(
            self: FunctionJobNode, input_channel: Any, output: Any, **kwargs: Any
        ) -> None:
            """Trace the node's delivery and gate input during the setup cases."""
            source: Any = GatedInput(input_channel) if starts_next else input_channel
            await execute(self, source, TraceWriter(output), **kwargs)

        async def ready_batch(reader: Any, first: Any) -> list[Any]:
            """Keep an initial result held or collect the full terminal-event batch."""
            held.set()
            if starts_next:
                await _await_batch_observer_interruption()
            results = [first, await reader.receive(), await reader.receive()]
            return sorted(results, key=lambda row: row[0].as_dict()["id"])

        monkeypatch.setattr(FunctionJobNode, "async_execute", gate_input)
        monkeypatch.setattr(function_node, "_with_waiting_rows", ready_batch)

    with pytest.raises(error_type) as raised:
        _run_observed(job, orchestrator, "continue", Observer())
    assert raised.value is original
    assert sorted(calls) == ([0] if starts_next else [0, 1, 2])
    assert sorted(submitted) == expected
    assert sent == []
    assert all(count == 1 for count in Counter(observed).values())
    assert observed.count((callback, int(starts_next))) == 1
    terminal = Counter(
        (row, hook) for hook, row in observed if hook in {"end", "crash"}
    )
    assert {row for row, _ in terminal} == {
        row for hook, row in observed if hook == "start"
    }
    if starts_next:
        assert terminal == Counter(
            [(0, "end" if orchestrator == "sync" else "crash"), (1, "crash")]
        )
    else:
        assert terminal == Counter([(0, callback), (1, "crash"), (2, "crash")])

    store = DeltaTableDatabase(tmp_path / "db")
    (path,) = [
        p
        for p in store.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    table = store.get_all_records(path)
    assert table is not None
    assert sorted(_values(table, "id")) == expected


@pytest.mark.parametrize("first_failure", ["record", "missing"])
def test_a_sync_side_effect_stops_at_its_fatal_record_write(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    first_failure: str,
) -> None:
    """Finish each delivery before invoking the next, honoring the failure policy."""
    from orcapod import PipelineJob
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases import DeltaTableDatabase
    from orcapod.errors import OrcapodDatabaseError
    from orcapod.sources import DictSource

    entries = _entries(_table(_source()), "vector")
    delivered: list[int] = []
    if first_failure == "missing":
        entries[0] = _missing_reference(entries[0])

    @function_pod(output_keys="ref", ctx_arg="ctx")
    def deliver(slot: int, ctx: InvocationContext) -> SpiralDBEntry:
        delivered.append(slot)
        return entries[slot]

    rows: Any = [{"id": i, "slot": i} for i in range(len(entries))]
    job = PipelineJob(name="deliver", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        deliver.pod(
            DictSource(rows, tag_columns=["id"], tag_only_columns=True), label="deliver"
        )
    if first_failure == "missing":
        summary = _run(job, "sync", "continue")
        assert summary.nodes["deliver"].failed == 1
        assert delivered == [0, 1, 2]
    else:

        def fail_record(*args: Any, **kwargs: Any) -> None:
            raise OrcapodDatabaseError("synthetic record failure")

        monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", fail_record)
        with pytest.raises(OrcapodDatabaseError, match="synthetic record failure"):
            _run(job, "sync", "continue")
        assert delivered == [0]


def test_async_transport_failure_keeps_results_already_recorded(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later input can reach the recorder while an earlier input is still waiting."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod import PipelineJob
    from orcapod.core.function_pod import FunctionPod
    from orcapod.databases import DeltaTableDatabase
    from orcapod.sources import DictSource

    table = _table(_source())
    vector = _entries(table, "vector")[1]
    embeddings = _entries(table, "embeddings")[2]
    started = asyncio.Event()
    recorded = asyncio.Event()
    wait_for_cancellation = asyncio.Event()
    interrupted: list[int] = []

    async def pick(slot: int) -> SpiralDBEntry:
        if slot == 0:
            started.set()
            try:
                await asyncio.wait_for(wait_for_cancellation.wait(), timeout=10)
            except asyncio.CancelledError:
                interrupted.append(slot)
                raise
        if slot == 2:
            await asyncio.wait_for(recorded.wait(), timeout=10)
            return embeddings
        await asyncio.wait_for(started.wait(), timeout=10)
        return vector

    class RecordGate(_CountingEvents):
        """Release the failing result once row 1's record has been written."""

        def on_data_end(self, node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
            self.__getattr__("on_data_end")(node, tag, *args, **kwargs)
            if node == "pick" and tag.as_dict()["id"] == 1:
                recorded.set()

    scan_keys = spiraldb_entries.scan_keys

    def fail_embeddings(table: Any, columns: Any, keys: Any) -> Any:
        if "embeddings" in columns:
            raise ConnectionError("synthetic transport failure")
        return scan_keys(table, columns, keys)

    monkeypatch.setattr(spiraldb_entries, "scan_keys", fail_embeddings)
    rows: Any = [{"id": i, "slot": i} for i in range(3)]
    source = DictSource(rows, tag_columns=["id"], tag_only_columns=True)
    root = tmp_path / "db"
    job = PipelineJob(name="arrival", database=DeltaTableDatabase(root))
    with job:
        FunctionPod.from_fn(
            pick, output_keys="ref", pod_config=PodConfig(max_concurrency=3)
        )(source, label="pick")
    events = RecordGate()
    with pytest.raises(Exception) as raised:
        _run_observed(job, "async", "continue", events)
    assert any(
        isinstance(error, ConnectionError) for error in _error_chain(raised.value)
    )
    assert interrupted == [0]
    assert events.terminal("pick") == {
        "0": ["data_crash"],
        "1": ["data_end"],
        "2": ["data_crash"],
    }
    reopened = DeltaTableDatabase(root)
    [path] = [
        p
        for p in reopened.list_table_paths()
        if p[1] == "pick" and p[-1].startswith("pdb")
    ]
    written = reopened.get_all_records(path)
    assert written is not None
    assert _values(written, "id") == [1]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        job.run(load_only=True)
        remaining = job.nodes["pick"].as_table()
    assert _values(remaining, "id") == [1]
    assert _entries(remaining, "ref") == [vector]
    assert (
        "On the asynchronous path, results reach the recorder in arrival order"
        in " ".join(_source_guide().split())
    )


@pytest.mark.parametrize("error_policy", ["continue", "fail_fast"])
def test_a_sync_node_end_observer_cannot_replace_the_hash_failure(
    stored: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    error_policy: str,
):
    """Preserve the original error in both the abort and fail-fast paths."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entry = _entries(_table(_source()), "vector")[0]

    def broken_scan(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    if error_policy == "continue":
        spiraldb_entries.clear_entry_cache()
        monkeypatch.setattr(spiraldb_entries, "scan_keys", broken_scan)
    else:
        entry = _missing_reference(entry)

    class FailingObserver(_CountingEvents):
        """Record callbacks before raising from the observer."""

        def on_data_crash(self, node: str, *args: Any, **kwargs: Any) -> None:
            self.__getattr__("on_data_crash")(node, *args, **kwargs)
            if node == "pick" and error_policy == "fail_fast":
                raise RuntimeError("synthetic crash observer failure")

        def on_node_end(self, node: str, *args: Any, **kwargs: Any) -> None:
            super().on_node_end(node, *args, **kwargs)
            if node == "pick":
                raise RuntimeError("synthetic node-end observer failure")

    job = _picking_job(tmp_path, [entry], [])
    events = FailingObserver()
    expected = RuntimeError if error_policy == "continue" else SpiralDBEntryMissingError
    with pytest.raises(expected) as raised:
        _run_observed(job, "sync", error_policy, events)
    if error_policy == "continue":
        assert (
            str(raised.value)
            == "Failed to process column 'ref': synthetic scan failure"
        )
        assert isinstance(raised.value.__cause__, ValueError)
    notes = getattr(raised.value, "__notes__", [])
    assert any("synthetic node-end observer failure" in note for note in notes)
    if error_policy == "fail_fast":
        assert any("synthetic crash observer failure" in note for note in notes)
    assert events.terminal("pick") == {"0": ["data_crash"]}
    assert events.ends_last("pick")


@pytest.mark.parametrize("error_policy", ["fail_fast", "continue"])
def test_an_input_read_error_after_a_missing_entry(
    stored: dict[str, Any], tmp_path: Path, error_policy: str
):
    """CodeRabbit on 9905e20 (function_node.py:3585): a sync input of references that
    fails when read after its second row, whose entry is missing. Under ``fail_fast``
    the missing row's failure is reported and raised, as the row-by-row path stops
    there before reading on; under ``continue`` the read error is raised after the
    rows read before it are hashed."""
    from orcapod import PipelineJob
    from orcapod.databases import DeltaTableDatabase

    @function_pod(output_keys=("size",))
    def size(vector: SpiralDBEntry) -> int:
        return len(vector.key)

    source = _source_with_a_missing_entry()
    job = PipelineJob(name="read", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        size.pod(source, label="size")
    node: Any = job.nodes["size"]
    real_hash = node._compute_instance_id
    hashed: list[int] = []

    def record_hash(tag: Any, data: Any) -> bytes:
        hashed.append(tag.as_dict()["id"])
        return real_hash(tag, data)

    node._compute_instance_id = record_hash  # the run's per-row path

    class Input:
        def __getattr__(self, name: str) -> Any:
            return getattr(source, name)

        def iter_data(self) -> Any:
            rows = iter(source.iter_data())
            yield next(rows)
            yield next(rows)
            raise RuntimeError("synthetic input read failure")

    events = _Events()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(BaseException) as raised:
            node.execute(Input(), observer=events, error_policy=error_policy)
    chain = _error_chain(raised.value)
    if error_policy == "fail_fast":
        assert any(isinstance(e, SpiralDBEntryMissingError) for e in chain)
        assert not any("synthetic input read failure" in str(e) for e in chain)
        assert events.terminal("size") == {"0": ["data_end"], "1": ["data_crash"]}
    else:
        assert hashed == [0, 1]
        assert any("synthetic input read failure" in str(e) for e in chain)


def test_a_commit_that_fails_in_a_held_batch_ends_every_row_held_behind_it(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 629cf51 (function_node.py:3182): when the commit after a held
    row's record fails, that row keeps its end, every row held behind it crashes
    with the commit's error before the node's end, reported once, and the commit's
    error is the one raised. Three held rows."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.errors import OrcapodDatabaseError

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [entries[0], entries[1], entries[2]], calls)
    real = FunctionJobNode._row_processed  # pyright: ignore[reportPrivateUsage]
    commits: list[int] = []

    def failing_first(self: Any) -> None:
        commits.append(1)
        if len(commits) == 1:
            raise OrcapodDatabaseError("synthetic commit failure")
        real(self)

    monkeypatch.setattr(FunctionJobNode, "_row_processed", failing_first)
    events = _CountingEvents()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "sync", "continue", events)
    chain = _error_chain(raised.value)
    assert isinstance(chain[0], OrcapodDatabaseError)
    assert "synthetic commit failure" in str(chain[0])
    assert events.terminal("pick") == {
        "0": ["data_end"],
        "1": ["data_crash"],
        "2": ["data_crash"],
    }
    assert events.ends_last("pick")


def test_an_aborted_async_record_stage_ends_every_held_row(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 629cf51 (function_node.py:5498): in ephemeral mode, stored
    results whose end events wait for their hash, when hashing one stops the run (a
    failing scan), every started row ends once, in a crash, before the node's end.
    The first run stores the three results but records none (their references name
    a missing entry), so the second run finds them in the result store."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.types import NodeConfig

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [_missing_reference(entries[0])] * 3, calls)
    assert _run(job, "async").nodes["pick"].failed == 3
    node = job.nodes["pick"]
    node.node_config = NodeConfig(is_result_ephemeral=True)
    node.set_ephemeral_database(InMemoryArrowDatabase())

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    events = _CountingEvents()
    calls.clear()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "async", "continue", events)
    assert any("synthetic scan failure" in str(e) for e in _error_chain(raised.value))
    started = {
        e.split(" ")[2] for e in events.events if e.startswith("data_start pick")
    }
    # CodeRabbit on 1e627fc (test line 2908): the three rows are started and held
    # before the scan fails, so the cleanup ends siblings held behind the failure.
    assert started == {"0", "1", "2"}
    assert events.terminal("pick") == {row: ["data_crash"] for row in started}
    assert events.ends_last("pick")


def test_an_observer_failing_on_a_held_crash_keeps_the_run_error(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Delta review of 7089f1f (function_node.py:5687): when the async record stage
    stops (a failing scan) with three rows held, an observer that raises on row 1's
    crash replaces nothing: rows 0 to 2 each get their crash, the node's end is
    reported, and the run raises the scan failure, with the observer's failure noted
    on it."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.types import NodeConfig

    entries = _entries(_table(_source()), "vector")
    calls: list[int] = []
    job = _picking_job(tmp_path, [_missing_reference(entries[0])] * 3, calls)
    assert _run(job, "async").nodes["pick"].failed == 3
    node = job.nodes["pick"]
    node.node_config = NodeConfig(is_result_ephemeral=True)
    node.set_ephemeral_database(InMemoryArrowDatabase())

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    class FailsOnRowOneCrash(_CountingEvents):
        """Records every event, then raises on row 1's crash."""

        def __getattr__(self, name: str) -> Any:
            record = super().__getattr__(name)
            if name != "on_data_crash":
                return record

            def crash(node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
                record(node, tag, *args, **kwargs)
                if tag.as_dict().get("id") == 1:
                    raise RuntimeError("synthetic cleanup observer failure")

            return crash

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
    events = FailsOnRowOneCrash()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "async", "continue", events)
    chain = _error_chain(raised.value)
    assert any("synthetic scan failure" in str(e) for e in chain)
    assert not any("synthetic cleanup observer failure" in str(e) for e in chain)
    notes = [note for e in chain for note in getattr(e, "__notes__", [])]
    assert any("synthetic cleanup observer failure" in note for note in notes)
    assert events.terminal("pick") == {row: ["data_crash"] for row in ("0", "1", "2")}
    assert events.ends_last("pick")


def test_an_observer_failing_on_the_active_async_crash_keeps_the_hash_error(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """The active async row's crash observer cannot replace its output hash error."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entry = _entries(_table(_source()), "vector")[0]
    job = _picking_job(tmp_path, [entry], [])

    def broken_scan(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    class FailsOnCrash(_CountingEvents):
        """Record the crash before raising from its callback."""

        def on_data_crash(self, node: str, tag: Any, data: Any, exc: Any) -> None:
            super().__getattr__("on_data_crash")(node, tag, data, exc)
            raise RuntimeError("synthetic crash observer failure")

    spiraldb_entries.clear_entry_cache()
    monkeypatch.setattr(spiraldb_entries, "scan_keys", broken_scan)
    events = FailsOnCrash()
    with pytest.raises(BaseException) as raised:
        _run_observed(job, "async", "continue", events)
    chain = _error_chain(raised.value)
    assert any("synthetic scan failure" in str(error) for error in chain)
    assert not any("synthetic crash observer failure" in str(error) for error in chain)
    notes = [note for error in chain for note in getattr(error, "__notes__", [])]
    assert any("synthetic crash observer failure" in note for note in notes)
    assert events.terminal("pick") == {"0": ["data_crash"]}
    assert events.ends_last("pick")


def test_an_observer_failing_on_a_sync_abort_keeps_the_hash_error(
    stored: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 1e627fc (function_node.py:3135): when a held result's hash
    raises another error than a missing entry (a failing scan) in a sync run under
    ``continue``, an observer that raises on a crash report replaces nothing: rows 0
    to 2 each get their crash, the node's end is reported, and the run raises the
    hash error, with the observer's failure noted on it. Once for the failing row's
    own report (row 0), once for a row held behind it (row 1)."""
    import orcapod.core.sources.spiraldb_entries as spiraldb_entries

    entries = _entries(_table(_source()), "vector")

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("synthetic scan failure")

    for failing_row in (0, 1):
        calls: list[int] = []
        job = _picking_job(
            tmp_path / str(failing_row), [entries[0], entries[1], entries[2]], calls
        )

        class FailsOnOneCrash(_CountingEvents):
            """Records every event, then raises on one row's crash."""

            def __getattr__(self, name: str) -> Any:
                record = super().__getattr__(name)
                if name != "on_data_crash":
                    return record

                def crash(node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
                    record(node, tag, *args, **kwargs)
                    if tag.as_dict().get("id") == failing_row:
                        raise RuntimeError("synthetic abort observer failure")

                return crash

        spiraldb_entries.clear_entry_cache()
        monkeypatch.setattr(spiraldb_entries, "scan_keys", broken)
        events = FailsOnOneCrash()
        with pytest.raises(BaseException) as raised:
            _run_observed(job, "sync", "continue", events)
        chain = _error_chain(raised.value)
        assert any("synthetic scan failure" in str(e) for e in chain)
        assert not any("synthetic abort observer failure" in str(e) for e in chain)
        notes = [note for e in chain for note in getattr(e, "__notes__", [])]
        assert any("synthetic abort observer failure" in note for note in notes)
        assert events.terminal("pick") == {
            row: ["data_crash"] for row in ("0", "1", "2")
        }
        assert events.ends_last("pick")


def test_a_primary_key_that_cannot_name_a_row_is_refused_beside_an_encoded_column(
    tmp_path: Path,
):
    """CodeRabbit on 629cf51 (spiraldb_table_source.py:599): a reference names its row
    by the primary key, so a source over a table with an encoded column and a binary
    primary-key column is refused when built, also with string ``record_id_columns``;
    the same table without the encoded column is accepted."""
    project = fake_spiral_sdk.ExternalProject(_PROJECT)
    rows = _plain_rows().append_column(
        "blob", pa.array([b"a", b"b", b"c"], pa.large_binary())
    )
    key = pa.schema([rows.schema.field("unit"), rows.schema.field("blob")])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        plain = project.create_table("default.binkey_plain", key_schema=key)
        plain.write(rows)
        encoded = project.create_table("default.binkey", key_schema=key)
        encoded.write(rows)
        encoded.write_encoded(
            "vector",
            _encoded_values(0),
            pa.field("vector", _STORAGE, metadata=_ENCODING),
        )
    assert _source("binkey_plain", record_id_columns=["unit", "time"]) is not None
    for kwargs in ({}, {"record_id_columns": ["unit", "time"]}):
        with pytest.raises(ValueError, match=r"'blob' has type large_binary"):
            _source("binkey", **kwargs)


def test_a_table_without_a_primary_key_is_refused_beside_an_encoded_column(
    stored: dict[str, Any],
):
    """Delta review of 7089f1f (spiraldb_table_source.py:416): a reference names its
    row by the primary key, so a table with an encoded column and an empty primary key
    is refused when built, also with explicit ``record_id_columns`` (which used to
    give references named ``row_0`` that could not be read). The same key metadata as
    ``test_a_table_without_a_key_schema_raises``; the table without the encoded
    column still builds with explicit ``record_id_columns``."""
    from unittest.mock import PropertyMock, patch

    from orcapod.databases.spiraldb_keyed.connector import SpiralDBTable

    with patch.object(
        SpiralDBTable, "key_columns", new_callable=PropertyMock, return_value=[]
    ):
        assert _source("plain", record_id_columns=["unit", "time"]) is not None
        for kwargs in ({}, {"record_id_columns": ["unit", "time"]}):
            with pytest.raises(ValueError, match="no primary key"):
                _source("encoded", **kwargs)


def test_two_reads_missing_one_version_together_share_its_handle(
    stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
):
    """CodeRabbit on 629cf51 (spiraldb_table_source.py:1199): when two reads open one
    version at once, the handle stored first is the one both use, so the version a
    reference records and the scan read are one snapshot. The race is simulated: the
    other read stores its handle while this one opens."""
    from orcapod.databases.spiraldb_keyed import connector

    source = _source()
    table: Any = source._handle  # pyright: ignore[reportPrivateUsage]
    real = connector._open_keyed_table_by_id  # pyright: ignore[reportPrivateUsage]
    first: list[Any] = []

    def racing(client: Any, table_id: str, asof: Any) -> Any:
        if not first:
            first.append(real(client, table_id, asof))
            table._versions[str(asof)] = first[0]  # the other read stored first
        return real(client, table_id, asof)

    monkeypatch.setattr(connector, "_open_keyed_table_by_id", racing)
    version = int(str(table._table.version_id))  # pyright: ignore[reportPrivateUsage]
    older = version - 1
    handles = [table._at(older), table._at(older)]  # pyright: ignore[reportPrivateUsage]
    assert handles[0] is first[0]
    assert handles[1] is first[0]
