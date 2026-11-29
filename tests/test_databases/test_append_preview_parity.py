"""Compare nested-cache previews to actual appends on each storing backend."""

from __future__ import annotations

import pickle
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import numpy as np

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from orcapod.contexts import resolve_context
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
)
from orcapod.databases.extension_aware_database import ExtensionAwareDatabase
from orcapod.databases.noop_database import NoOpArrowDatabase
from orcapod.databases.sqlite_connector import SQLiteConnector
from orcapod.errors import InputValidationError
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter

_PATH = ("records",)
_KEY = "key"


def _batches(change: str) -> tuple[pa.Table, pa.Table]:
    """Make a seed row and a distinct incoming row with the specified change."""
    text_types = {
        "string": pa.string(),
        "large_string": pa.large_string(),
        "string_view": pa.string_view(),
    }
    if change in text_types:
        held_value = pa.field("value", pa.string())
        new_value = pa.field("value", text_types[change])
        held_values, new_values = ["one"], ["two"]
    else:
        held_value = pa.field(
            "value", pa.int64(), nullable=change not in ("nullability", "typed null")
        )
        new_value = held_value
        held_values, new_values = [1], [2]
        if change == "type":
            new_value = pa.field("value", pa.float64())
            new_values = [2.5]
        elif change in ("nullability", "typed null"):
            new_value = held_value.with_nullable(True)
            if change == "typed null":
                new_values = [None]
        elif change == "metadata":
            new_value = held_value.with_metadata({b"unit": b"seconds"})
        elif change == "logical identifier":
            new_value = held_value.with_metadata(
                {
                    b"ARROW:extension:name": b"example.int",
                    b"ARROW:extension:metadata": b'{"value_hash":"stored","version":1}',
                }
            )

    key = pa.field(_KEY, pa.large_binary())
    other = pa.field("other", pa.int64())
    seed = pa.Table.from_arrays(
        [pa.array([b"first"]), pa.array(held_values, held_value.type), pa.array([1])],
        schema=pa.schema([key, held_value, other]),
    )
    incoming = pa.Table.from_arrays(
        [pa.array([b"second"]), pa.array(new_values, new_value.type), pa.array([2])],
        schema=pa.schema([key, new_value, other]),
    )
    if change == "extra":
        incoming = incoming.append_column("extra", pa.array([3]))
    elif change == "missing":
        incoming = incoming.drop(["other"])
    elif change == "reordered":
        incoming = incoming.select(["other", _KEY, "value"])
    return seed, incoming


_BACKENDS = [
    "memory",
    "extension-memory",
    "delta",
    "delta-evolution",
    "extension-delta",
    "connector",
    "noop",
]
_PREVIEWS = {"memory", "extension-memory"}


def _converter() -> UniversalTypeConverter:
    """Get the built-in context's converter, including its logical type registry."""
    converter = resolve_context(None).type_converter
    assert isinstance(converter, UniversalTypeConverter)
    return converter


def _open_database(backend: str, path: Path) -> Callable[[], ArrowDatabaseProtocol]:
    """Open a fresh reader or a fresh view of the same in-memory store."""
    if backend in _PREVIEWS:
        memory = InMemoryArrowDatabase()
        if backend == "memory":
            return memory.at
        return ExtensionAwareDatabase(memory, _converter()).at
    if backend == "connector":
        return lambda: ConnectorArrowDatabase(SQLiteConnector(path / "append.sqlite"))
    if backend == "noop":
        return NoOpArrowDatabase
    if backend == "extension-delta":
        return lambda: ExtensionAwareDatabase(
            DeltaTableDatabase(path, allow_schema_evolution=False),
            _converter(),
        )
    return lambda: DeltaTableDatabase(
        path, allow_schema_evolution=backend == "delta-evolution"
    )


def _assert_same_rows(first: pa.Table | None, second: pa.Table | None) -> None:
    """Compare every field including metadata, then compare rows by record ID."""
    if first is None or second is None:
        assert first is second
    else:
        assert first.schema.equals(second.schema, check_metadata=True)
        assert first.sort_by(_KEY).equals(second.sort_by(_KEY), check_metadata=True)


def _append_error(
    database: ArrowDatabaseProtocol, incoming: pa.Table
) -> type[Exception] | None:
    """Return the exact exception class observed at the real append."""
    try:
        database.add_records(_PATH, incoming, record_id_column=_KEY, flush=True)
    except Exception as exc:  # noqa: BLE001
        return type(exc)
    return None


def _assert_preview_matches_append(
    backend: str, open_database: Callable[[], ArrowDatabaseProtocol], incoming: pa.Table
) -> tuple[type[Exception] | None, pa.Table | None]:
    """Check preview parity or explicit deferral against a reopened reader."""
    database = open_database()
    stored = database.get_all_records(_PATH, record_id_column=_KEY)
    preview = None
    preview_error = None
    try:
        preview = database.preview_appended_rows(_PATH, incoming, record_id_column=_KEY)
    except Exception as exc:  # noqa: BLE001  # compare the exact public exception class
        preview_error = type(exc)

    _assert_same_rows(
        stored, open_database().get_all_records(_PATH, record_id_column=_KEY)
    )
    # Append on the same handle too, so a preview that queued rows cannot pass as read-only.
    _assert_same_rows(stored, database.get_all_records(_PATH, record_id_column=_KEY))
    append_error = _append_error(database, incoming)
    actual = open_database().get_all_records(_PATH, record_id_column=_KEY)

    if backend in _PREVIEWS:
        assert preview_error is append_error
        if append_error is None:
            assert preview is not None
            _assert_same_rows(preview, actual)
    else:
        assert preview is None and preview_error is None

    if append_error is not None:
        _assert_same_rows(
            stored, database.get_all_records(_PATH, record_id_column=_KEY)
        )
        _assert_same_rows(stored, actual)
    return append_error, actual


@pytest.mark.parametrize("backend", _BACKENDS)
@pytest.mark.parametrize("empty", [False, True], ids=["nonempty", "empty"])
@pytest.mark.parametrize(
    "change",
    [
        "same",
        "extra",
        "missing",
        "type",
        "nullability",
        "typed null",
        "metadata",
        "logical identifier",
        "reordered",
        "string",
        "large_string",
        "string_view",
    ],
)
def test_append_preview_parity(
    backend: str, empty: bool, change: str, tmp_path: Path
) -> None:
    """Check compatibility of layouts, types, metadata and empty appends."""
    open_database = _open_database(backend, tmp_path)
    seed, incoming = _batches(change)
    if empty:
        incoming = incoming.slice(0, 0)
    elif change == "typed null":
        # Insert a valid row before the invalid NULL to check transaction rollback.
        valid = pa.Table.from_pylist(
            [{"key": b"valid", "value": 3, "other": 4}], schema=incoming.schema
        )
        incoming = pa.concat_tables([valid, incoming])

    assert _append_error(open_database(), seed) is None
    append_error, actual = _assert_preview_matches_append(
        backend, open_database, incoming
    )

    if backend == "noop":
        assert append_error is None and actual is None
    elif empty:
        assert append_error is None and actual is not None and actual.num_rows == 1
    elif backend == "connector":
        if change == "typed null":
            assert append_error is sqlite3.IntegrityError
        elif change in {"extra", "missing", "type", "metadata", "logical identifier"}:
            assert append_error is ValueError
        else:
            assert append_error is None and actual is not None and actual.num_rows == 2
    elif backend not in _PREVIEWS:
        if change in {"type", "typed null", "metadata"}:
            assert append_error is InputValidationError
        else:
            assert append_error is None and actual is not None and actual.num_rows == 2
            if backend != "delta-evolution" and change == "nullability":
                # Delta's merge accepts the value while retaining the required field.
                assert not actual.schema.field("value").nullable
            if backend == "delta-evolution" and change == "logical identifier":
                assert (
                    actual.schema.field("value").metadata
                    == incoming.schema.field("value").metadata
                )


def test_extension_preview_defers_a_read_error() -> None:
    """Logical-type restoration may fail on readback after a valid raw append."""
    _, incoming = _batches("logical identifier")
    memory = InMemoryArrowDatabase()
    database = ExtensionAwareDatabase(memory, _converter())
    assert (
        database.preview_appended_rows(_PATH, incoming, record_id_column=_KEY) is None
    )
    assert memory.get_all_records(_PATH, record_id_column=_KEY) is None

    assert _append_error(database, incoming) is None
    _assert_same_rows(incoming, memory.get_all_records(_PATH, record_id_column=_KEY))
    with pytest.raises(ValueError, match="metadata has no"):
        _ = database.get_all_records(_PATH, record_id_column=_KEY)


@dataclass
class _Payload:
    value: int


@pytest.fixture(scope="module", params=["path", "uuid", "user-class", "array"])
def logical_batches(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> dict[bool, tuple[pa.Table, pa.Table]]:
    """Build live logical values and read the same files without their Arrow registry."""
    annotations_and_values = {
        "path": (Path, [Path("/a"), Path("/b")]),
        "uuid": (UUID, [UUID(int=1), UUID(int=2)]),
        "user-class": (_Payload, [_Payload(1), _Payload(2)]),
        "array": (np.ndarray, [np.array([1, 2]), np.array([3, 4])]),
    }
    annotation, values = annotations_and_values[request.param]
    converter = _converter()
    live = converter.python_dicts_to_arrow_table(
        [
            {"key": key, "value": value}
            for key, value in zip((b"first", b"second"), values, strict=True)
        ],
        {"key": bytes, "value": annotation},
    )
    assert isinstance(live.schema.field("value").type, pa.ExtensionType)
    paths = tmp_path_factory.mktemp("append-preview")
    files = [paths / "first.parquet", paths / "second.parquet"]
    live_batches = (live.slice(0, 1), live.slice(1, 1))
    for table, file in zip(live_batches, files, strict=True):
        pq.write_table(table, file)
    # A fresh PyArrow process has no Orcapod extension registrations. Pickling the
    # plain Arrow arrays preserves their extension metadata across the process boundary.
    tables = subprocess.check_output(
        [
            sys.executable,
            "-c",
            "import pickle, sys; import pyarrow.parquet as pq; "
            "sys.stdout.buffer.write(pickle.dumps(tuple(map(pq.read_table, sys.argv[1:]))))",
            *map(str, files),
        ]
    )
    parquet_batches: tuple[pa.Table, pa.Table] = pickle.loads(tables)
    for table in parquet_batches:
        field = table.schema.field("value")
        assert not isinstance(field.type, pa.ExtensionType)
        assert b"ARROW:extension:name" in (field.metadata or {})
    return {False: live_batches, True: parquet_batches}


def _with_nullability(table: pa.Table, nullable: bool) -> pa.Table:
    """Set only the logical field's nullability, keeping its other attributes."""
    field = table.schema.field("value")
    return table.set_column(1, field.with_nullable(nullable), table.column(1))


@pytest.mark.parametrize("backend", _BACKENDS)
@pytest.mark.parametrize("parquet", [False, True], ids=["live", "parquet"])
@pytest.mark.parametrize(
    "held_nullable", [False, True], ids=["held-required", "held-nullable"]
)
@pytest.mark.parametrize(
    "incoming_nullable", [False, True], ids=["incoming-required", "incoming-nullable"]
)
def test_logical_append_preview_parity(
    backend: str,
    parquet: bool,
    held_nullable: bool,
    incoming_nullable: bool,
    logical_batches: dict[bool, tuple[pa.Table, pa.Table]],
    tmp_path: Path,
) -> None:
    """Compare the represented field types, nullability and metadata after reopening."""
    open_database = _open_database(backend, tmp_path)
    seed, incoming = logical_batches[parquet]
    seed = _with_nullability(seed, held_nullable)
    incoming = _with_nullability(incoming, incoming_nullable)

    database = open_database()
    if backend == "connector":
        # SQLite does not persist the logical fields in this matrix.
        assert _append_error(database, seed) is not None
        assert (
            database.preview_appended_rows(_PATH, incoming, record_id_column=_KEY)
            is None
        )
        assert open_database().get_all_records(_PATH, record_id_column=_KEY) is None
        return
    assert _append_error(database, seed) is None
    append_error, actual = _assert_preview_matches_append(
        backend, open_database, incoming
    )
    if backend == "noop":
        assert append_error is None and actual is None
    elif held_nullable == incoming_nullable:
        assert append_error is None and actual is not None and actual.num_rows == 2
        if backend.startswith("extension"):
            assert isinstance(actual.schema.field("value").type, pa.ExtensionType)
