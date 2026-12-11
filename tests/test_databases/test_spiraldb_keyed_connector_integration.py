"""Conformance of reading: the same tests on the fake and, opt-in, on SpiralDB (ITL-1186).

The fake's runs are always on. The live runs need ``SPIRAL_INTEGRATION_TESTS=1``,
``SPIRAL_PROJECT_ID`` and a sign-in spiral-sdk finds in the environment (CI:
``SPIRAL_CLIENT_ID`` and ``SPIRAL_PRIVATE_KEY``, see ``RELEASING.md``); with the first two
set, a missing sign-in fails the tests rather than skipping them. ``SPIRAL_SERVER_URL``
names another address.

The viewer-only check also needs ``SPIRAL_VIEWER_CLIENT_ID`` and
``SPIRAL_VIEWER_KEY_FILE`` for a workload with viewer access to the test project.

Spiral SDK cannot drop keyed tables. The reading cases seed a fixed set of tables once
and reuse their snapshots to avoid overlapping fragments on each run. Live point-range
cases open and verify the existing fixtures without seeding. Advance the default
dataset version when the seed data changes. Use ``ORCAPOD_SPIRAL_CONFORMANCE_DATASET``
to select another dataset for that version. The discovery cases run Orcapod jobs with
fixed names in a fixed writable dataset, overridable with
``ORCAPOD_SPIRAL_DISCOVERY_DATASET``. A repeat run reuses the stored results and checks
that discovery makes no pod calls after the job run.
"""

from __future__ import annotations

import datetime as dt
import decimal
import math
import operator
import os
import struct
import uuid
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import patch

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineRepository
from orcapod.databases import (
    ConnectorArrowDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed import schema_table as st
from orcapod.databases.spiraldb_keyed.connector import SpiralDBTableNotFoundError
from orcapod.errors import SpiralDBWritePermissionError
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition, col
from orcapod.utils.arrow_utils import normalize_to_large_types
from tests.test_core.sources.test_discovered_results import (
    assert_discovery_without_function_module,
)
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_pipeline.test_pipeline_repository import _run_job

_LIVE = os.environ.get("SPIRAL_INTEGRATION_TESTS") == "1"
_PROJECT = os.environ.get("SPIRAL_PROJECT_ID", "")
_URL = os.environ.get("SPIRAL_SERVER_URL", "https://api.spiraldb.dev")
_DATASET = os.environ.get(
    "ORCAPOD_SPIRAL_CONFORMANCE_DATASET", "orcapod_conformance_v2"
)
_DISCOVERY_DATASET = os.environ.get(
    "ORCAPOD_SPIRAL_DISCOVERY_DATASET", "orcapod_discovery_conformance"
)


@pytest.mark.skipif(
    not (_LIVE and _PROJECT),
    reason="Set SPIRAL_INTEGRATION_TESTS=1 and SPIRAL_PROJECT_ID",
)
@pytest.mark.parametrize(
    ("scope", "job_name"),
    [
        ("string", "daily-run.v1__raw"),
        ("tuple", ("samples-west.v2__stored", "daily-run.v1__raw")),
    ],
    ids=["string", "tuple"],
)
def test_live_discovery_recovers_an_ordinary_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scope: str,
    job_name: str | tuple[str, ...],
) -> None:
    """Recover exact stored paths and open the results without the original pod module."""
    with ExitStack() as connectors:

        def open_database() -> ConnectorArrowDatabase:
            connector = connectors.enter_context(
                SpiralDBKeyedConnector(
                    _PROJECT, _DISCOVERY_DATASET, {"server.url": _URL}, writable=True
                )
            )
            return ConnectorArrowDatabase(connector).at(scope)

        assert_discovery_without_function_module(
            open_database,
            ("spiral-live", "", _PROJECT, _DISCOVERY_DATASET, scope),
            tmp_path,
            monkeypatch,
            job_name=job_name,
            expect_all_calls=False,
        )


@pytest.mark.skipif(
    not (_LIVE and _PROJECT),
    reason="Set SPIRAL_INTEGRATION_TESTS=1 and SPIRAL_PROJECT_ID",
)
def test_live_viewer_cannot_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise the store's refusal to create a publication table as a viewer."""
    viewer = os.environ.get("SPIRAL_VIEWER_CLIENT_ID")
    key_file = os.environ.get("SPIRAL_VIEWER_KEY_FILE")
    if not viewer or not key_file or not Path(key_file).is_file():
        pytest.skip("Set SPIRAL_VIEWER_CLIENT_ID and SPIRAL_VIEWER_KEY_FILE")
    monkeypatch.setenv("SPIRAL_CLIENT_ID", viewer)
    monkeypatch.setenv("SPIRAL_PRIVATE_KEY", Path(key_file).read_text())
    dataset = f"{_DISCOVERY_DATASET}_{uuid.uuid4().hex}"
    overrides = {"server.url": _URL}
    with (
        SpiralDBKeyedConnector(
            _PROJECT, dataset, overrides, writable=True
        ) as connector,
        SpiralDBKeyedConnector(_PROJECT, dataset, overrides) as reader,
    ):
        assert connector.get_publisher_identity() == f"workload:{viewer}"
        assert reader.get_table_names() == []
        repository = PipelineRepository(ConnectorArrowDatabase(connector))
        job = _run_job("viewer-check", InMemoryArrowDatabase(), 10, run=False)
        with pytest.raises(
            SpiralDBWritePermissionError, match="likely no write access"
        ) as raised:
            repository.publish(job)
        assert isinstance(raised.value.__cause__, connector_module.sp.SpiralError)
        assert reader.get_table_names() == []


_INNER = pa.struct([pa.field("q", pa.int8()), pa.field("b", pa.large_string(), False)])
_UNITS = pa.schema(
    [
        pa.field("zz", pa.int64(), False, {"unit": "mV"}),
        pa.field(
            "g",
            pa.struct(
                [
                    pa.field("z", pa.int8(), False),
                    pa.field("a", _INNER, False),
                    pa.field("m", pa.large_string()),
                ]
            ),
            False,
        ),
        pa.field("k1", pa.large_string(), False),
        pa.field("aa", pa.float64()),
        pa.field(
            "ls",
            pa.large_list(pa.struct([("z", pa.int8()), ("a", pa.int8())])),
        ),
        pa.field("k2", pa.int32(), False),
        pa.field("fx", pa.list_(pa.field("item", pa.float32(), False), 2)),
    ],
    metadata={"who": "conformance"},
)
_ROWS = pa.Table.from_pylist(
    [
        {
            "zz": i,
            "g": {"z": i, "a": {"q": None, "b": "x"}, "m": None},
            "k1": key,
            "aa": None if i == 1 else i / 2,
            "ls": [{"z": 1, "a": 2}],
            "k2": i % 2,
            "fx": [1.0, 2.0],
        }
        for i, key in enumerate(["b", "a", "c"])
    ],
    schema=_UNITS,
)
_TYPED = pa.table(
    {
        "k": pa.array([1, 2, 3], pa.int64()),
        "h": pa.array([0.5, -0.0, float("nan")], pa.float64()).cast(pa.float16()),
        "f": pa.array([0.1, -0.0, float("nan")], pa.float32()),
        "d": pa.array([0.1, -0.0, float("nan")]),
        "s": pa.array(["x", "é", None], pa.large_string()),
        "b": pa.array([b"x", b"", None], pa.large_binary()),
        "u": pa.array([2**64 - 1, 0, 1], pa.uint64()),
        "sec": pa.array([1, 2, 3], pa.timestamp("s")),
        "utc": pa.array([1, 2, 3], pa.timestamp("us", tz="UTC")),
        "d32": pa.array([0, 1, None], pa.date32()),
    }
)


def _ranges() -> pa.Table:
    """Return the ``ranges`` rows: every type a range takes, and a float column (ITL-998).

    Integers of every width at both ends; timestamps of every unit, naive, in UTC and in
    a daylight-saving zone, before and after 1970, with values one unit apart; dates, and
    ``date64`` values that are not midnight; a null in every column but the key. ``x``
    holds the floats whose order decided that a float range is refused.
    """
    columns: dict[str, Any] = {"k": pa.array(range(10), pa.int64())}
    for name in (
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "int8",
        "int16",
        "int32",
        "int64",
    ):
        arrow_type = getattr(pa, name)()
        signed = name.startswith("int")
        high = 2 ** (arrow_type.bit_width - signed) - 1
        low = -high - 1 if signed else 0
        values = [low, low + 1, 0, 7, 7, None, 3, high - 1, high, 5]
        columns[name] = pa.array(values, arrow_type)
    timestamp: Any = pa.timestamp  # its stubs take literal units only
    seconds = [-315_619_200, 0, 1_793_511_000, 1_793_514_600, 1_793_514_600]
    seconds += [None, 4_102_444_800, 1_793_514_600, 1, -1]
    for unit, per_second in (("s", 1), ("ms", 10**3), ("us", 10**6), ("ns", 10**9)):
        counts = [None if s is None else s * per_second for s in seconds]
        counts[7] = 1_793_514_600 * per_second + 1  # one unit after a stored value
        for zone in (None, "UTC", "America/New_York"):
            name = f"ts_{unit}_{zone or 'naive'}".replace("America/New_York", "ny")
            arrow_type = timestamp(unit, zone)
            columns[name] = pa.array(counts, pa.int64()).view(arrow_type)
    days = [-400, 0, 1, 20_000, 20_000, None, 30_000, -719_162, 2, 5]
    columns["d32"] = pa.array(days, pa.int32()).view(pa.date32())
    day = 86_400_000
    columns["d64"] = pa.array(
        [None if d is None else d * day for d in days], pa.int64()
    ).view(pa.date64())
    off_midnight = [None if d is None else d * day + (d % 3) * 3_600_000 for d in days]
    columns["d64_off"] = pa.array(off_midnight, pa.int64()).view(pa.date64())
    nan, negative_nan = struct.unpack(
        "<2d", struct.pack("<2Q", 0x7FF8 << 48, 0xFFF8 << 48)
    )
    floats = [nan, negative_nan, -0.0, 0.0, math.inf, -math.inf, 1.5, None, 2.5, -3.0]
    columns["x"] = pa.array(floats, pa.float64())
    return pa.table(columns)


_RANGES = _ranges()
_READ_FIXTURES = (
    ("units", ("k2", "k1"), _ROWS),
    ("typed", ("k",), _TYPED),
    ("ranges", ("k",), _RANGES),
)


@dataclass(frozen=True)
class _Place:
    """Where the tables are."""

    project: str
    dataset: str
    overrides: dict[str, str] | None

    def connector(self) -> SpiralDBKeyedConnector:
        """Return a new connector."""
        return SpiralDBKeyedConnector(self.project, self.dataset, self.overrides)

    def source(self, name: str, **options: Any) -> SpiralDBTableSource:
        """Return a source on a table."""
        return SpiralDBTableSource(
            self.project,
            name,
            dataset=self.dataset,
            overrides=self.overrides,
            tag_only_columns=True,
            **options,
        )


def _fixture_type(arrow_type: pa.DataType) -> object:
    """Compare types independently of SDK offsets, field order, and nullability."""
    if pa.types.is_struct(arrow_type):
        fields = sorted(arrow_type, key=operator.attrgetter("name"))
        return ("struct", [(field.name, _fixture_type(field.type)) for field in fields])
    if pa.types.is_fixed_size_list(arrow_type):
        return (
            "fixed_size_list",
            arrow_type.list_size,
            _fixture_type(arrow_type.value_type),
        )
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        return ("list", _fixture_type(arrow_type.value_type))
    return normalize_to_large_types(arrow_type, keep_null=True)


def _matches_fixture_schema(actual: pa.Schema, expected: pa.Schema) -> bool:
    """Compare stored column types before the scan's values can be cast."""
    return set(actual.names) == set(expected.names) and all(
        _fixture_type(actual.field(field.name).type) == _fixture_type(field.type)
        for field in expected
    )


def _matches_fixture(
    actual: pa.Table, expected: pa.Table, keys: tuple[str, ...]
) -> bool:
    """Compare scanned rows in key order, treating identical floating-point bits as equal."""
    if actual.num_rows != expected.num_rows or set(actual.column_names) != set(
        expected.column_names
    ):
        return False
    sort_keys: list[tuple[str, Literal["ascending", "descending"]]] = [
        (key, "ascending") for key in keys
    ]
    expected = expected.sort_by(sort_keys)
    try:
        actual = actual.select(expected.column_names).cast(expected.schema)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        return False
    actual = actual.sort_by(sort_keys)
    for scanned, written in zip(actual.columns, expected.columns, strict=True):
        if pa.types.is_floating(written.type):
            bits = {16: pa.uint16(), 32: pa.uint32(), 64: pa.uint64()}[
                written.type.bit_width
            ]
            if (
                not scanned.combine_chunks()
                .view(bits)
                .equals(written.combine_chunks().view(bits))
            ):
                return False
        elif not scanned.equals(written):
            return False
    return True


def _require_fixture_snapshots(client: Any, schema_table: Any, scope: st.Scope) -> None:
    """Validate the registry and each captured version without scanning data tables."""
    rows, marker = st.read_rows(schema_table.scan().to_table().to_pylist())
    if marker is None:
        raise st.TableSchemaError("the schema registry has no completion marker")
    st.require_complete(scope.project, scope.dataset, rows, marker)
    if marker["plan_digest"] != scope.plan_digest:
        raise st.TableSchemaError(
            "the completion marker is for a different fixture plan"
        )
    expected_names = sorted(name for name, _, _ in _READ_FIXTURES)
    if sorted(row.table_name for row in rows.values()) != expected_names:
        raise st.TableSchemaError(
            "the completion marker does not cover the expected fixtures"
        )

    by_name = {row.table_name: row for row in rows.values()}
    for name, keys, _ in _READ_FIXTURES:
        row = by_name[name]
        table = connector_module._open_keyed_table(  # pyright: ignore[reportPrivateUsage]  # use the SDK lookup and its missing-table handling
            client, scope.project, scope.dataset, name
        )
        if (
            row.key_columns != keys
            or table is None
            or (table.resource_id, tuple(table.key_columns), int(table.version_id))
            != (row.table_id, keys, row.captured_version)
        ):
            raise st.TableSchemaError(
                f"read fixture {name!r} no longer matches its captured snapshot"
            )


def _open_existing_fixture(client: Any, place: _Place) -> None:
    """Require a complete fixture without creating or modifying any table."""
    scope = st.Scope(place.project, place.dataset, "0" * 64)
    registry = connector_module._open_keyed_table(  # pyright: ignore[reportPrivateUsage]  # SDK read-only lookup
        client, place.project, place.dataset, st.SCHEMA_TABLE
    )
    try:
        if registry is None or not st.require_schema_table(registry):
            raise st.TableSchemaError("the fixture has no completed schema registry")
        _require_fixture_snapshots(client, registry, scope)
    except st.TableSchemaError as exc:
        pytest.skip(f"Read-only SpiralDB conformance fixture unavailable: {exc.reason}")


def _seed(client: Any, place: _Place) -> None:
    """Create the fixed read fixtures once, resuming an interrupted first seed."""
    project = client.project(place.project)
    schemas = project.create_keyed_table(
        place.dataset, st.SCHEMA_TABLE, st.KEY_SCHEMA, exist_ok=True
    )
    scope = st.Scope(place.project, place.dataset, "0" * 64)
    try:
        if st.require_schema_table(schemas):
            _require_fixture_snapshots(client, schemas, scope)
            return
    except st.TableSchemaError as exc:
        raise st.TableSchemaError(
            f"Read fixtures in dataset {place.dataset!r}: {exc.reason}. "
            "Please choose a clean dataset using ORCAPOD_SPIRAL_CONFORMANCE_DATASET."
        ) from exc

    rows = []
    for name, keys, data in _READ_FIXTURES:
        key_schema = pa.schema([data.schema.field(k) for k in keys])
        table = project.create_keyed_table(
            place.dataset, name, key_schema, exist_ok=True
        )
        found = table.schema()
        if found.names == list(keys):
            table = table.append(data)
            found = table.schema()
        elif not _matches_fixture_schema(found, data.schema) or not _matches_fixture(
            table.scan(limit=data.num_rows + 1).to_table(), data, keys
        ):
            raise ValueError(
                f"Read fixture {name!r} in dataset {place.dataset!r} has an unexpected schema or rows. "
                "Please choose a clean dataset using ORCAPOD_SPIRAL_CONFORMANCE_DATASET."
            )
        metadata = data.schema.metadata
        presented = pa.schema(
            [_in_order(f, data.schema.field(f.name)) for f in found],
            metadata={key: value for key, value in metadata.items()}
            if metadata
            else None,
        )
        rows.append(
            st.SchemaRow(
                table.resource_id,
                name,
                tuple(table.key_columns),
                presented.serialize().to_pybytes(),
                st.FROM_RECORD,
                int(table.version_id),
            )
        )
    schemas.append(
        pa.Table.from_pylist(
            [
                {"written_at": "", "written_by": "", **values}
                for values in (
                    *(row.stored() for row in rows),
                    st.marker_values(scope, rows),
                )
            ],
            schema=st.ROW_SCHEMA,
        )
    )


def _in_order(found: Any, written: Any) -> Any:
    """Return the written field with its struct fields in SpiralDB's order."""
    if not pa.types.is_struct(written.type):
        return written
    return written.with_type(
        pa.struct([_in_order(f, written.type.field(f.name)) for f in found.type])
    )


_LIVE_ONLY = pytest.mark.skipif(
    not (_LIVE and _PROJECT),
    reason="Set SPIRAL_INTEGRATION_TESTS=1 and SPIRAL_PROJECT_ID",
)
_READ_ONLY_FIXTURE = pytest.mark.parametrize(
    "place",
    ["fake", pytest.param("live-read-only", marks=_LIVE_ONLY)],
    indirect=True,
    scope="module",
)


@pytest.fixture(scope="module", params=["fake", pytest.param("live", marks=_LIVE_ONLY)])
def place(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[_Place]:
    """Seed a fake or writable fixture, or verify an existing live fixture."""
    if request.param == "fake":
        root: Path = tmp_path_factory.mktemp("spiral")
        with fake.install(root):
            made = _Place("p", _DATASET, None)
            _seed(fake.FakeClient(), made)
            yield made
        return
    made = _Place(_PROJECT, _DATASET, {"server.url": _URL})
    with made.connector() as connector:
        client = connector._client  # pyright: ignore[reportPrivateUsage]  # direct SDK fixture access
        if request.param == "live-read-only":
            _open_existing_fixture(client, made)
        else:
            _seed(client, made)
    yield made


@pytest.mark.parametrize("complete", [True, False], ids=["existing", "incomplete"])
def test_existing_live_fixture_opens_without_create(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, complete: bool
) -> None:
    with fake.install(tmp_path):
        client = fake.FakeClient()
        if complete:
            _seed(client, _Place("p", _DATASET, None))
        else:
            client.project("p").create_keyed_table(
                _DATASET, st.SCHEMA_TABLE, st.KEY_SCHEMA
            )
        monkeypatch.setattr(import_module(__name__), "_PROJECT", "p")

        def refuse_write(*args: Any, **kwargs: Any) -> None:
            raise AssertionError("read-only fixture attempted a create or write")

        monkeypatch.setattr(fake.FakeProject, "create_keyed_table", refuse_write)
        monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse_write)
        monkeypatch.setattr(fake.FakeKeyedTable, "writer", refuse_write)
        fixture = place.__wrapped__(SimpleNamespace(param="live-read-only"), None)  # pyright: ignore[reportFunctionMemberAccess]  # pytest's decorated fixture wrapper
        try:
            if complete:
                assert next(fixture).project == "p"
            else:
                with pytest.raises(pytest.skip.Exception, match="fixture unavailable"):
                    next(fixture)
        finally:
            fixture.close()


def test_reopening_a_seeded_fixture_keeps_its_snapshots(tmp_path: Path) -> None:
    """A second setup reuses the read fixtures without publishing new fragments."""
    with fake.install(tmp_path):
        client = fake.FakeClient()
        place = _Place("p", _DATASET, None)
        _seed(client, place)
        names = ("units", "typed", "ranges", st.SCHEMA_TABLE)
        versions = [
            client.keyed_table(place.project, place.dataset, name).version_id
            for name in names
        ]

        scans = list(fake.scan_log)
        _seed(client, place)

        assert fake.scan_log == scans
        assert [
            client.keyed_table(place.project, place.dataset, name).version_id
            for name in names
        ] == versions


@pytest.mark.parametrize(
    ("difference", "reverse_scan"),
    [(None, False), ("value", False), (None, True), ("type", False)],
    ids=["matching", "mismatched-value", "reversed-scan", "mismatched-type"],
)
def test_resuming_seed_checks_existing_fixture_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    difference: str | None,
    reverse_scan: bool,
) -> None:
    """Complete an interrupted seed only when the existing rows match."""
    with fake.install(tmp_path):
        client = fake.FakeClient()
        place = _Place("p", "reused_fixture", None)
        project = client.project(place.project)
        registry = project.create_keyed_table(
            place.dataset, st.SCHEMA_TABLE, st.KEY_SCHEMA
        )
        versions = {}
        for name, keys, data in _READ_FIXTURES:
            if difference is not None and name == "ranges":
                index = data.column_names.index("int16")
                column = (
                    data.column("int16").cast(pa.int32())
                    if difference == "type"
                    else pa.array([42] * data.num_rows, pa.int16())
                )
                data = data.set_column(index, "int16", column)
            table = project.create_keyed_table(
                place.dataset, name, pa.schema([data.schema.field(key) for key in keys])
            )
            table = table.append(data)
            versions[table.resource_id] = table.version_id

        if reverse_scan:
            original_to_table = fake.FakeScan.to_table

            def reversed_rows(scan: fake.FakeScan) -> pa.Table:
                rows = original_to_table(scan)
                indices = pa.array(range(rows.num_rows - 1, -1, -1), pa.int64())
                return rows.take(indices)

            monkeypatch.setattr(fake.FakeScan, "to_table", reversed_rows)

        if difference is not None:
            with pytest.raises(
                ValueError, match=r"reused_fixture.*choose a clean dataset"
            ):
                _seed(client, place)
            latest = client.keyed_table_by_id(registry.resource_id)
            assert latest.version_id == registry.version_id
        else:
            _seed(client, place)
            latest = client.keyed_table_by_id(registry.resource_id)
            assert st.require_schema_table(latest)
        assert {
            table_id: client.keyed_table_by_id(table_id).version_id
            for table_id in versions
        } == versions


@pytest.mark.parametrize(
    ("marker", "diagnostic"),
    [
        ("missing", "no completion marker"),
        ("other-dataset", "was written for dataset"),
        ("partial", "does not cover the expected fixtures"),
    ],
)
def test_reopening_fixture_requires_a_scoped_completion_marker(
    tmp_path: Path, marker: str, diagnostic: str
) -> None:
    """The registry must cover every fixture and belong to this dataset."""
    with fake.install(tmp_path):
        client = fake.FakeClient()
        place = _Place("p", "reused_fixture", None)
        table = client.project(place.project).create_keyed_table(
            place.dataset, "ranges", pa.schema([_RANGES.schema.field("k")])
        )
        table = table.append(_RANGES)
        fake.migrate(
            place.project,
            {"ranges": table.schema()},
            dataset=place.dataset,
            complete=marker == "partial",
        )
        if marker == "other-dataset":
            registry = client.keyed_table(place.project, place.dataset, st.SCHEMA_TABLE)
            rows, _ = st.read_rows(registry.scan().to_table().to_pylist())
            wrong_scope = st.Scope(place.project, "other_fixture", "0" * 64)
            registry.append(
                pa.Table.from_pylist(
                    [st.marker_values(wrong_scope, rows.values())], schema=st.ROW_SCHEMA
                )
            )

        with pytest.raises(
            st.TableSchemaError,
            match=rf"reused_fixture.*{diagnostic}.*choose a clean dataset",
        ):
            _seed(client, place)


def test_reopening_fixture_rejects_rows_appended_after_seeding(tmp_path: Path) -> None:
    """A completed fixture must still point at the snapshots captured at seed time."""
    with fake.install(tmp_path):
        client = fake.FakeClient()
        place = _Place("p", "reused_fixture", None)
        _seed(client, place)
        table = client.keyed_table(place.project, place.dataset, "ranges")
        extra = _RANGES.slice(0, 1).set_column(0, "k", pa.array([100], pa.int64()))
        changed = table.append(extra)

        with pytest.raises(ValueError, match=r"ranges.*choose a clean dataset"):
            _seed(client, place)
        assert (
            client.keyed_table_by_id(table.resource_id).version_id == changed.version_id
        )


def test_the_listing_holds_the_tables_and_not_the_schema_table(place: _Place) -> None:
    names = place.connector().get_table_names()
    assert {"units", "typed"} <= set(names)
    assert st.SCHEMA_TABLE not in names
    assert names == sorted(names)


def test_the_presented_schema(place: _Place) -> None:
    connector = place.connector()
    schema = connector.get_arrow_schema("units")
    assert connector.get_pk_columns("units") == ["k2", "k1"]
    assert schema.names == ["k2", "k1", "aa", "fx", "ls", "zz", "g"]
    group = schema.field("g").type
    assert [f.name for f in group] == ["m", "z", "a"]
    assert [f.name for f in group.field("a").type] == ["b", "q"]
    assert [f.name for f in schema.field("ls").type.value_type] == ["z", "a"]
    assert schema.metadata == {b"who": b"conformance"}
    assert schema.field("zz").metadata == {b"unit": b"mV"}
    assert [f.name for f in schema if not f.nullable] == ["k2", "k1", "zz", "g"]
    assert not group.field("z").nullable
    assert group.field("m").nullable
    assert not group.field("a").type.field("b").nullable
    for batch in connector.scan_batches("units"):
        assert batch.schema.equals(schema, check_metadata=True)


def test_rows_in_key_order_with_their_values(place: _Place) -> None:
    table = pa.Table.from_batches(place.connector().scan_batches("units"))
    keys = list(zip(table["k2"].to_pylist(), table["k1"].to_pylist()))
    assert keys == [(0, "b"), (0, "c"), (1, "a")]
    by_key = {(r["k2"], r["k1"]): r for r in _ROWS.to_pylist()}
    assert [by_key[k] for k in keys] == table.to_pylist()


def test_source_identity_and_rows(place: _Place) -> None:
    source = place.source("units")
    assert source.source_id == (
        f"spiraldb_table_v1:{place.project}.{place.dataset}.units@"
        f"{place.connector().get_spiral_table_id('units')}"
    )
    tags, data = source.output_schema()
    assert dict(tags) == {"k2": int, "k1": str}
    assert data["zz"] is int
    rows = [(t.as_dict(), d.as_dict()) for t, d in source.iter_data()]
    assert [t["k1"] for t, _ in rows] == ["b", "c", "a"]
    again = place.source("units")
    assert again.content_hash() == source.content_hash()
    assert again.pipeline_hash() == source.pipeline_hash()


@pytest.mark.parametrize("limit", [1, 2, 3, 9])
def test_limit_reads_the_first_keys(place: _Place, limit: int) -> None:
    table = pa.Table.from_batches(place.connector().scan_batches("units", limit=limit))
    assert table["k1"].to_pylist() == ["b", "c", "a"][:limit]


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        ({"h": 0.5}, [1]),
        ({"h": -0.0}, [2]),
        ({"h": math.nan}, [3]),
        ({"f": -0.0}, [2]),
        ({"f": math.nan}, [3]),
        ({"d": 0.1}, [1]),
        ({"d": 0.0}, []),
        ({"s": "é"}, [2]),
        ({"b": b""}, [2]),
        ({"u": 2**64 - 1}, [1]),
        ({"u": 0}, [2]),
        ({"sec": dt.datetime(1970, 1, 1, 0, 0, 1)}, [1]),
        ({"utc": dt.datetime(1970, 1, 1, 0, 0, 0, 2, dt.timezone.utc)}, [2]),
        ({"d32": dt.date(1970, 1, 2)}, [2]),
        ({"s": "x", "k": 1}, [1]),
        ({"k": 1, "s": "é"}, []),
        ({"h": 0.5, "s": "x"}, [1]),
        ({"s": "x", "h": 0.5}, [1]),
        ({"k": 1, "s": "x"}, [1]),
        ({"s": "é", "k": 1}, []),
    ],
)
def test_where(place: _Place, where: dict[str, Any], expected: list[int]) -> None:
    batches = place.connector().scan_batches("typed", where=Condition.of(where))
    assert [k for b in batches for k in b.column("k").to_pylist()] == expected


@pytest.mark.parametrize("value", [0.1, 1e300])
def test_direct_scan_refuses_inexact_float32_equality(
    place: _Place, value: float
) -> None:
    with place.connector() as connector:
        with pytest.raises(TypeError, match="cannot hold .* exactly"):
            list(connector.scan_batches("typed", where=Condition.of(f=value)))


def test_counts(place: _Place) -> None:
    table = place.connector().lookup_table("units")
    assert table.count_rows(at_most=2) == 2
    assert table.row_count_estimate() == 3


def test_versions(place: _Place) -> None:
    connector = place.connector()
    version = connector.get_table_version("units")
    assert version > 0
    pinned = pa.Table.from_batches(connector.scan_batches("units", asof=version))
    latest = pa.Table.from_batches(connector.scan_batches("units"))
    assert pinned.equals(latest)


def test_a_missing_table_and_dataset(place: _Place) -> None:
    with pytest.raises(SpiralDBTableNotFoundError):
        place.connector().lookup_table("absent")
    missing = SpiralDBKeyedConnector(place.project, "absent_dataset", place.overrides)
    with pytest.raises(SpiralDBTableNotFoundError):
        missing.lookup_table("absent")
    assert missing.get_table_names() == []


def test_an_early_close(place: _Place) -> None:
    batches: Any = place.connector().scan_batches("units")
    assert next(batches).num_rows > 0
    batches.close()


# ---------------------------------------------------------------------------- ranges

_RANGE_OPERATORS = {
    "<": (operator.lt, pc.less),
    "<=": (operator.le, pc.less_equal),
    ">": (operator.gt, pc.greater),
    ">=": (operator.ge, pc.greater_equal),
}


def _range_bounds(name: str) -> tuple[Any, Any, Any]:
    """Return a low, a middle and a high bound for a ``ranges`` column, as ``where``
    takes them (a stored value where the column holds one exactly)."""
    arrow_type = _RANGES.schema.field(name).type
    if pa.types.is_integer(arrow_type):
        return (_RANGES[name][1].as_py(), 7, _RANGES[name][7].as_py())
    if pa.types.is_date(arrow_type):
        epoch = dt.date(1970, 1, 1)
        return (
            epoch,
            epoch + dt.timedelta(days=20_000),
            epoch + dt.timedelta(days=30_000),
        )
    zone = dt.timezone.utc if arrow_type.tz is not None else None
    moments = [
        dt.datetime(1970, 1, 1),
        dt.datetime(2026, 11, 1, 6, 30),
        dt.datetime(2100, 1, 1),
    ]
    low, middle, high = (m.replace(tzinfo=zone) for m in moments)
    return low, middle, high


_RANGE_COLUMNS = [n for n in _RANGES.column_names if n not in ("k", "x")]


def _keys_where(place: _Place, condition: Condition) -> list[Any]:
    """Return the keys the connector reads under ``condition``, in order."""
    batches = place.connector().scan_batches("ranges", where=condition)
    return [k for b in batches for k in b.column("k").to_pylist()]


def _pyarrow_keys(*masks: Any) -> list[Any]:
    """Return the keys of the rows where every mask holds (a null holds not)."""
    keep = pc.fill_null(masks[0], False)
    for mask in masks[1:]:
        keep = pc.and_(keep, pc.fill_null(mask, False))
    return _RANGES.filter(keep)["k"].to_pylist()


@pytest.mark.filterwarnings("ignore::orcapod.errors.UnrecordedTableSchemaWarning")
@pytest.mark.parametrize("name", _RANGE_COLUMNS)
def test_a_range_of_every_type_reads_pyarrows_rows(place: _Place, name: str) -> None:
    """Each operator with a bound, and ``between``, on every type a range takes."""
    column = _RANGES[name]
    arrow_type = column.type
    low, middle, high = _range_bounds(name)
    for python_op, arrow_op in _RANGE_OPERATORS.values():
        expected = _pyarrow_keys(arrow_op(column, pa.scalar(middle, arrow_type)))
        assert _keys_where(place, python_op(col(name), middle)) == expected, name
    expected = _pyarrow_keys(
        pc.greater_equal(column, pa.scalar(low, arrow_type)),
        pc.less_equal(column, pa.scalar(high, arrow_type)),
    )
    assert _keys_where(place, col(name).between(low, high)) == expected


@_READ_ONLY_FIXTURE
@pytest.mark.parametrize("members", [[1, -1, 0, 1], [0, 1, -1]])
def test_point_ranges_read_integer_key_prefixes(
    place: _Place, members: list[int]
) -> None:
    source = place.source("units")
    restricted = source.where(col("k2").is_in(members), col("zz") >= 1).head(2)
    rows = restricted.as_table()
    assert list(zip(rows["k2"].to_pylist(), rows["k1"].to_pylist(), strict=True)) == [
        (0, "c"),
        (1, "a"),
    ]
    with pytest.raises(TypeError, match="int"):
        source.where(col("k2").is_in([0, 1.0]))


@_READ_ONLY_FIXTURE
@pytest.mark.parametrize("members", [["c", "absent", "b", "c"], ["b", "c", "absent"]])
def test_point_ranges_read_later_keys_with_projection_and_limit(
    place: _Place, members: list[str]
) -> None:
    condition = Condition.of(col("k1").is_in(members), col("zz") >= 1, k2=0)
    with place.connector() as connector:
        table = connector.lookup_table("units")
        batches = list(table.scan_batches(where=condition, columns=["zz"], limit=1))
    rows = pa.Table.from_batches(batches)
    assert rows.column_names == ["zz"]
    assert rows["zz"].to_pylist() == [2]


@_READ_ONLY_FIXTURE
def test_point_ranges_and_local_filter_apply_limit_to_matching_rows(
    place: _Place,
) -> None:
    source = place.source("typed", limit=1)
    restricted = source.where(
        k=[3, 1, 2, 2, 100],
        s=["é", *(f"absent{i}" for i in range(513))],
    )
    assert restricted.as_table()["k"].to_pylist() == [2]


@_READ_ONLY_FIXTURE
def test_sdk_point_ranges_replay_request_order_and_overlaps(place: _Place) -> None:
    sp: Any = connector_module.sp
    with place.connector() as connector:
        table = connector.lookup_table("units")._at(None)  # pyright: ignore[reportPrivateUsage]  # SDK conformance
        leading = sp.KeyBound((sp.literal(0, pa.int32()),))
        later = sp.KeyBound((sp.literal(0, pa.int32()), sp.literal("c", pa.string())))
        full_range = sp.KeyRange(later, later)
        prefix_range = sp.KeyRange(leading, leading)
        replay = [full_range, prefix_range, full_range]
        assert table.scan(["k1"], key_ranges=replay).to_table()["k1"].to_pylist() == [
            "c",
            "b",
            "c",
            "c",
        ]
        selected = table.scan(
            ["k1"],
            key_ranges=replay,
            filter=sp.gte(sp.column("zz"), sp.literal(1, pa.int64())),
            limit=2,
        ).to_table()
        assert selected["k1"].to_pylist() == ["c", "c"]


def test_the_service_orders_floats_by_total_order(place: _Place) -> None:
    """Why a float range is refused (ITL-998, D14; ITL-1477): through the SDK alone, a
    positive NaN is above every number, the negative NaN below, and -0.0 below 0.0."""
    sp: Any = connector_module.sp
    connector = place.connector()
    with connector:
        table = connector.lookup_table("ranges")._at(None)  # pyright: ignore[reportPrivateUsage]  # the SDK's handle, for an SDK-only scan
        zero = sp.literal(0.0, pa.float64())

        def keys(predicate: Any) -> list[int]:
            return table.scan(filter=predicate).to_table()["k"].to_pylist()

        assert keys(sp.gt(sp.column("x"), zero)) == [0, 4, 6, 8]  # NaN, inf, 1.5, 2.5
        assert keys(sp.lt(sp.column("x"), zero)) == [1, 2, 5, 9]  # -NaN, -0.0, -inf, -3
        assert keys(sp.eq(sp.column("x"), zero)) == [3]  # not -0.0


@pytest.mark.filterwarnings("ignore::orcapod.errors.UnrecordedTableSchemaWarning")
def test_a_source_reads_a_window_with_an_equality_and_a_limit(place: _Place) -> None:
    """Through the source: a window and an equality, with and without a limit; a float
    range is refused before any read."""
    window = (col("ts_us_UTC") >= dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)) & (
        col("int64") < 7
    )
    expected = _pyarrow_keys(
        pc.greater_equal(_RANGES["ts_us_UTC"], pa.scalar(0, pa.timestamp("us", "UTC"))),
        pc.less(_RANGES["int64"], pa.scalar(7, pa.int64())),
    )
    source = place.source("ranges").where(window)
    assert source.as_table()["k"].to_pylist() == expected
    limited = place.source("ranges", limit=2).where(window)
    assert limited.as_table()["k"].to_pylist() == expected[:2]
    with pytest.raises(TypeError, match="integer, timestamp or date"):
        place.source("ranges").where(col("x") > 0.0)


def _client(place: _Place) -> Any:
    """Return an SDK client on the place, for the test's own reads and writes."""
    if place.overrides is None:
        return fake.FakeClient()
    return place.connector()._client  # pyright: ignore[reportPrivateUsage]  # the SDK's client, for the test's own writes


def test_table_metadata(place: _Place) -> None:
    """Table metadata as measured with spiral-sdk 0.16.78 (the fake's ``table-metadata``).

    Fixed keys only, so a live table does not grow from run to run.
    """
    client = _client(place)
    key = pa.schema([pa.field("k", pa.large_string(), False)])
    table = client.project(place.project).create_keyed_table(
        place.dataset, "table_metadata", key, exist_ok=True
    )
    token = uuid.uuid4().hex.encode()
    table.set_metadata({"conformance.a": token, "conformance.b": b"before"})
    table.set_metadata({"conformance.b": token, "conformance.empty": b""})
    found = table.get_metadata()
    assert found["conformance.a"] == token  # an upsert keeps the other keys
    assert found["conformance.b"] == token
    assert found["conformance.empty"] == b""  # stored as empty, not deleted

    # Not versioned: a snapshot taken before a write sees metadata set after it, and a
    # metadata write makes no snapshot.
    before = client.keyed_table(place.project, place.dataset, "table_metadata")
    after = before.append(
        pa.table({"k": pa.array(["r"], pa.large_string()), "v": pa.array([token])})
    )
    after.set_metadata({"conformance.after": token})
    assert before.get_metadata()["conformance.after"] == token
    pinned = client.keyed_table_by_id(before.resource_id, asof=int(before.version_id))
    assert pinned.get_metadata()["conformance.after"] == token
    again = client.keyed_table(place.project, place.dataset, "table_metadata")
    assert again.version_id == after.version_id

    # Limits: a key up to 255 UTF-8 bytes, a key and its value together up to 8,192.
    table.set_metadata(
        {"m" * 255: b"x" * (8192 - 255), "conformance.max": b"x" * (8192 - 15)}
    )
    for refused in (
        {"m" * 256: token},
        {"conformance.big": b"x" * (8192 - 15 + 1)},
        {"m" * 255: b"x" * (8192 - 255 + 1)},
    ):
        with pytest.raises(Exception, match=r"status 400"):  # noqa: PT011  # the SDK's error type differs from the fake's
            table.set_metadata(refused)
    found = table.get_metadata()
    assert found["m" * 255] == b"x" * (8192 - 255)
    assert "m" * 256 not in found
    assert "conformance.big" not in found


def test_the_fake_keeps_concurrent_upserts_of_different_keys(tmp_path: Path) -> None:
    """Two clients upserting different keys at once keep both (measured live, 0.16.78).

    Review of PR 589, finding 1: each read waits for the other writer's read, so an
    upsert that is not atomic would lose one key.
    """
    import threading

    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        made = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        both_read = threading.Barrier(2, timeout=0.5)
        original = fake._Store.metadata  # pyright: ignore[reportPrivateUsage]  # the read an upsert starts from

        def metadata_after_the_other_read(self: Any, table_id: str) -> dict[str, bytes]:
            found = original(self, table_id)
            try:
                _ = both_read.wait()
            except threading.BrokenBarrierError:
                pass  # an atomic upsert holds the other writer back: no meeting
            return found

        def upsert(name: str) -> None:
            fake.FakeClient().keyed_table_by_id(made.resource_id).set_metadata(
                {name: b"1"}
            )

        with patch.object(fake._Store, "metadata", metadata_after_the_other_read):  # pyright: ignore[reportPrivateUsage]
            writers = [threading.Thread(target=upsert, args=(n,)) for n in "ab"]
            for w in writers:
                w.start()
            for w in writers:
                w.join()
        assert made.get_metadata() == {"a": b"1", "b": b"1"}


# ------------------------------------------------ the database codec (ITL-1497)


map_of: Any = pa.map_  # the stubs lack keys_sorted


def _codec_rows() -> pa.Table:
    """Rows of a database table: names the codec escapes, and every kept kind of value."""
    from orcapod.databases import spiral_database_codec

    utc = dt.timezone.utc
    inner = pa.struct([pa.field("a.b", pa.int8(), False), pa.field("__c", pa.int8())])
    keys = [b"r0", b"r1", b"r2"]
    columns: dict[str, Any] = {  # pyarrow arrays of several types
        spiral_database_codec.KEY_COLUMN: pa.array(keys, pa.large_binary()),
        "__data_context": pa.array(["std:v1:default"] * 3, pa.large_string()),
        "a.b": pa.array([1, 2, None], pa.int64()),
        "$x": pa.array([True, None, False]),
        "*": pa.array([b"", b"\x00", None], pa.large_binary()),
        "ok$*;": pa.array([0, 2**64 - 1, None], pa.uint64()),
        "ts_utc": pa.array(
            [
                dt.datetime.max.replace(tzinfo=utc),
                dt.datetime.min.replace(tzinfo=utc),
                None,
            ],
            pa.timestamp("us", tz="UTC"),
        ),
        "ts_ns": pa.array([2**63 - 1, -(2**63), 0], pa.int64()).view(
            pa.timestamp("ns", tz="-03:30")
        ),
        "time": pa.array([-1, 86_400_000_000, None], pa.int64()).view(pa.time64("us")),
        "f32": pa.array([0x7FC00001, 0x80000000, 0xFF800001], pa.uint32()).view(
            pa.float32()
        ),
        "d32": pa.array(
            [decimal.Decimal("1.23"), None, decimal.Decimal("-0.01")],
            pa.decimal32(5, 2),
        ),
        "d64": pa.array([86_400_000 + 1, 0, None], pa.int64()).view(pa.date64()),
        "s": pa.array([{"a.b": 1, "__c": None}] * 3, inner),
        "ls": pa.array(
            [[{"a.b": 1, "__c": 2}, {"a.b": 2, "__c": None}], None, []],
            pa.large_list(inner),
        ),
        "fl": pa.array(
            [[{"a.b": 1, "__c": 2}], None, [{"a.b": 3, "__c": None}]],
            pa.list_(inner, 1),
        ),
        "m": pa.array(
            [[("b", 1), ("a", 2)], None, []],
            map_of(pa.large_string(), pa.int64(), keys_sorted=True),
        ),
        "n": pa.array([None, None, None], pa.null()),
    }
    return pa.table(columns)


def test_the_database_codec_round_trips(place: _Place) -> None:
    """Encoded rows written through spiral-sdk and decoded back are the rows, exactly.

    A fixed table and fixed rows, so a live run writes the same rows each time.
    """
    from orcapod.databases import spiral_database_codec

    rows = _codec_rows()
    manifest = spiral_database_codec.new_manifest(
        ("conformance", "rdb_v1"), "test", rows.schema
    )
    encoded = spiral_database_codec.encode_rows(rows)
    key = pa.schema(
        [pa.field(spiral_database_codec.KEY_COLUMN, pa.large_binary(), False)]
    )
    client = _client(place)
    table = client.project(place.project).create_keyed_table(
        place.dataset, "database_codec", key, exist_ok=True
    )
    table = table.append(encoded)
    read_back = client.keyed_table_by_id(table.resource_id).scan().to_table()
    decoded = spiral_database_codec.decode_rows(read_back, manifest)
    order = pa.array(
        sorted(
            range(decoded.num_rows),
            key=lambda i: decoded[spiral_database_codec.KEY_COLUMN][i].as_py(),
        ),
        pa.int64(),
    )
    got = decoded.take(order)
    want = rows.cast(spiral_database_codec.logical_schema(rows.schema))
    assert got.schema.equals(want.schema, check_metadata=True)
    for name in want.column_names:
        a, b = got.column(name).combine_chunks(), want.column(name).combine_chunks()
        if pa.types.is_floating(a.type):
            assert a.view(pa.uint32()).equals(b.view(pa.uint32())), name
        else:
            assert a.equals(b), name


@pytest.mark.parametrize(
    "column",
    [
        pa.table({"*": pa.array([1])}),
        pa.table({"": pa.array([1])}),
        pa.table({"__x": pa.array([1])}),
        pa.table({"$x": pa.array([1])}),
        pa.table({"a.b": pa.array([1])}),
        pa.table({"s": pa.array([{"a.b": 1}], pa.struct([("a.b", pa.int8())]))}),
        pa.table({"t": pa.array([86_400], pa.int32()).view(pa.time32("s"))}),
        pa.table({"t": pa.array([-1], pa.int64()).view(pa.time64("ns"))}),
        pa.table({"b": pa.array([b"ab"], pa.binary(2))}),
        pa.table({"s": pa.array([{"a": 1}, None], pa.struct([("a", pa.int8())]))}),
        pa.table({"s": pa.array([{}], pa.struct([]))}),
    ],
    ids=lambda t: f"{t.schema.names[0]!r}: {t.schema.types[0]}",
)
def test_what_the_database_codec_avoids_is_refused(
    place: _Place, column: pa.Table
) -> None:
    """The service refuses each name and value the codec never writes; nothing is written."""
    client = _client(place)
    key = pa.schema([pa.field("k", pa.large_string(), False)])
    table = client.project(place.project).create_keyed_table(
        place.dataset, "database_codec_refusals", key, exist_ok=True
    )
    n = column.num_rows
    rows = column.add_column(
        0, "k", pa.array([f"r{i}" for i in range(n)], pa.large_string())
    )
    with pytest.raises(Exception):  # noqa: B017, PT011  # the SDK's error type differs from the fake's
        _ = table.append(rows)
    again = client.keyed_table_by_id(table.resource_id)
    assert again.version_id == table.version_id


def test_a_duration_is_stored_and_read_back_as_given(place: _Place) -> None:
    """A duration column is accepted from spiral-sdk 0.16.80 and read back with its unit
    and value (the fake's ``unsupported``; 0.16.78 refused it). Written to the table of
    the refusals above, which already holds this column and row: no new table."""
    column = pa.table({"d": pa.array([1], pa.duration("s"))})
    got = _written_and_read(place, "database_codec_refusals", column)
    assert got.schema.field("d").type == pa.duration("s")
    assert got.column("d").to_pylist() == [dt.timedelta(seconds=1)]


def _written_and_read(place: _Place, name: str, column: pa.Table) -> pa.Table:
    """Write ``column`` under keys r0... to a fixed table and read those rows back."""
    client = _client(place)
    key = pa.schema([pa.field("k", pa.large_string(), False)])
    table = client.project(place.project).create_keyed_table(
        place.dataset, name, key, exist_ok=True
    )
    keys = pa.array([f"r{i}" for i in range(column.num_rows)], pa.large_string())
    table = table.append(column.add_column(0, "k", keys))
    read = client.keyed_table_by_id(table.resource_id).scan().to_table()
    return read.filter(pc.is_in(read.column("k"), keys)).sort_by("k")


def test_a_zero_width_fixed_size_list_of_strings_round_trips(place: _Place) -> None:
    """Review of PR 590, finding 3 (the fake's rebuild of a zero-width list)."""
    value = [[], None, []]
    column = pa.table({"z": pa.array(value, pa.list_(pa.large_string(), 0))})
    got = _written_and_read(place, "zero_width_lists", column)
    assert got.column("z").to_pylist() == value


def test_nul_is_cut_in_nested_field_names(place: _Place) -> None:
    """Review of PR 590, finding 4: the service cuts a name at NUL at every depth
    (measured live with spiral-sdk 0.16.78)."""
    inner = pa.struct([("x\0y", pa.int8()), ("z", pa.int8())])
    column = pa.table(
        {
            "s": pa.array([{"x\0y": 1, "z": 2}], inner),
            "l": pa.array([[{"x\0y": 3, "z": 4}]], pa.large_list(inner)),
        }
    )
    got = _written_and_read(place, "nul_in_field_names", column)
    assert got.column("s").to_pylist() == [{"x": 1, "z": 2}]
    assert got.column("l").to_pylist() == [[{"x": 3, "z": 4}]]


def test_the_fake_never_shows_a_half_written_metadata_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CodeRabbit on PR 589: a reader during a metadata write sees a whole mapping.

    Every file write is made to call a reader after it has truncated its file and before
    it has written anything.
    """
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        table = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        table.set_metadata({"a": b"1"})
        seen: list[dict[str, bytes]] = []
        original = Path.write_bytes

        def write_bytes_with_a_reader(self: Path, data: Any) -> int:
            with self.open("wb") as handle:
                handle.flush()
                seen.append(
                    fake.FakeClient()
                    .keyed_table_by_id(table.resource_id)
                    .get_metadata()
                )
            return original(self, data)

        # The fake writes every file with ``write_bytes`` (ITL-2257).
        monkeypatch.setattr(Path, "write_bytes", write_bytes_with_a_reader)
        table.set_metadata({"b": b"2"})
        monkeypatch.undo()
        assert seen == [{"a": b"1"}]
        assert table.get_metadata() == {"a": b"1", "b": b"2"}


@pytest.mark.parametrize("child", ["x", "x\0y"])
def test_a_null_under_a_non_null_column_is_refused_whatever_its_names(
    place: _Place, child: str
) -> None:
    """Review of PR 590 (round 2): cutting a nested name at NUL keeps the column's flag."""
    client = _client(place)
    key = pa.schema([pa.field("k", pa.large_string(), False)])
    table = client.project(place.project).create_keyed_table(
        place.dataset, "nul_names_non_null", key, exist_ok=True
    )
    item = pa.struct([(child, pa.int8())])
    schema = pa.schema(
        [
            pa.field("k", pa.large_string(), False),
            pa.field("l", pa.large_list(item), nullable=False),
        ]
    )
    rows = pa.Table.from_arrays(
        [
            pa.array(["r0", "r1"], pa.large_string()),
            pa.array([[{child: 1}], None], pa.large_list(item)),
        ],
        schema=schema,
    )
    with pytest.raises(Exception):  # noqa: B017, PT011  # the SDK's error type differs from the fake's
        _ = table.append(rows)


def _encoded(array: Any, how: str) -> Any:
    """``array`` (of two equal values) dictionary-encoded or run-end encoded, built
    from parts, as pyarrow encodes no struct itself."""
    one = array.slice(0, 1)
    if how == "dictionary":
        return pa.DictionaryArray.from_arrays(pa.array([0, 0], pa.int32()), one)
    return pa.RunEndEncodedArray.from_arrays(pa.array([2], pa.int32()), one)


@pytest.mark.parametrize("how", ["dictionary"])
def test_the_fake_refuses_an_encoded_time_outside_a_day(
    tmp_path: Path, how: str
) -> None:
    """CodeRabbit on PR 590: the time rule holds inside encoded arrays too. (pyarrow
    refuses to build a run-end-encoded array of such a time, so only a dictionary can
    carry one.)"""
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        table = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        times = pa.array([-1, -1], pa.int64()).view(pa.time64("ns"))
        rows = pa.table(
            {"k": pa.array(["a", "b"], pa.large_string()), "t": _encoded(times, how)}
        )
        with pytest.raises(fake.SpiralError, match="time"):
            _ = table.append(rows)


@pytest.mark.parametrize("how", ["dictionary", "run_end"])
def test_the_fake_cuts_nul_in_names_inside_encoded_arrays(
    tmp_path: Path, how: str
) -> None:
    """CodeRabbit on PR 590: the NUL rule holds inside encoded arrays too."""
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        table = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        values = pa.array([{"x\0y": 1}, {"x\0y": 1}], pa.struct([("x\0y", pa.int8())]))
        rows = pa.table(
            {"k": pa.array(["a", "b"], pa.large_string()), "s": _encoded(values, how)}
        )
        stored = table.append(rows).scan().to_table()
        assert stored.column("s").to_pylist() == [{"x": 1}, {"x": 1}]


def test_the_fake_cuts_nul_in_names_inside_nested_encoded_arrays(
    tmp_path: Path,
) -> None:
    """CodeRabbit on PR 590 (round 2): an encoded struct inside a list is cut too."""
    with fake.install(tmp_path):
        key = pa.schema([pa.field("k", pa.large_string(), False)])
        table = fake.FakeClient().project("p").create_keyed_table("d", "t", key)
        one = pa.array([{"x\0y": 1}], pa.struct([("x\0y", pa.int8())]))
        encoded = pa.DictionaryArray.from_arrays(pa.array([0, 0], pa.int32()), one)
        lists = pa.LargeListArray.from_arrays(pa.array([0, 1, 2], pa.int64()), encoded)
        rows = pa.table({"k": pa.array(["a", "b"], pa.large_string()), "l": lists})
        stored = table.append(rows).scan().to_table()
        assert stored.column("l").to_pylist() == [[{"x": 1}], [{"x": 1}]]


# ---------------------------------- verification r3 of PR 590 (0dc34c95)


class _ProbeExtension(pa.ExtensionType):
    """An extension type of the tests' own, over any storage."""

    def __init__(self, storage: Any) -> None:
        super().__init__(storage, "orcapod.test.probe")

    def __arrow_ext_serialize__(self) -> bytes:
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type: Any, serialized: bytes) -> Any:
        return cls(storage_type)


def _struct_one(name: str) -> Any:
    return pa.array([{name: 1}], pa.struct([(name, pa.int8())]))


def _dictionary_of(values: Any, n: int) -> Any:
    return pa.DictionaryArray.from_arrays(pa.array([0] * n, pa.int32()), values)


def test_a_sliced_nullable_list_of_encoded_structs_round_trips(place: _Place) -> None:
    """A null row of a sliced list over dictionary-encoded structs is kept (measured
    live with spiral-sdk 0.16.78: such a list is stored as its decoded values)."""
    lists = pa.LargeListArray.from_arrays(
        pa.array([0, 1, 2, 3], pa.int64()),
        _dictionary_of(_struct_one("x"), 3),
        mask=pa.array([False, True, False]),
    )
    got = _written_and_read(
        place, "sliced_encoded_lists", pa.table({"l": lists.slice(1, 2)})
    )
    assert got.column("l").to_pylist() == [None, [{"x": 1}]]


@pytest.mark.parametrize("encoded", [False, True], ids=["plain", "dictionary"])
def test_nul_is_cut_in_names_inside_an_extension(place: _Place, encoded: bool) -> None:
    """An extension column is stored as its storage, its struct names cut at NUL (measured
    live with spiral-sdk 0.16.78 for a plain struct)."""
    storage = _struct_one("x\0y")
    if encoded:
        storage = _dictionary_of(storage, 1)
    column = pa.ExtensionArray.from_storage(_ProbeExtension(storage.type), storage)
    got = _written_and_read(
        place, f"nul_in_extension_{encoded}", pa.table({"e": column})
    )
    assert got.column("e").to_pylist() == [{"x": 1}]


def test_a_reserved_name_inside_an_encoded_struct_is_refused(place: _Place) -> None:
    """Measured live with spiral-sdk 0.16.78: a struct field named ``$a`` is refused, also
    when the struct is dictionary-encoded."""
    client = _client(place)
    key = pa.schema([pa.field("k", pa.large_string(), False)])
    table = client.project(place.project).create_keyed_table(
        place.dataset, "reserved_in_encoded", key, exist_ok=True
    )
    rows = pa.table(
        {
            "k": pa.array(["r0", "r1"], pa.large_string()),
            "s": _dictionary_of(_struct_one("$a"), 2),
        }
    )
    with pytest.raises(Exception, match="reserved"):  # noqa: B017, PT011  # the SDK's error type differs from the fake's
        _ = table.append(rows)
