"""Compare nested-cache previews to actual appends on each storing backend."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
)
from orcapod.databases.sqlite_connector import SQLiteConnector
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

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


@pytest.mark.parametrize("backend", ["memory", "delta", "connector"])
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
    """The real append and preview agree on acceptance and exception class."""
    database: ArrowDatabaseProtocol
    if backend == "memory":
        database = InMemoryArrowDatabase()
    elif backend == "delta":
        database = DeltaTableDatabase(tmp_path)
    else:
        database = ConnectorArrowDatabase(SQLiteConnector(tmp_path / "append.sqlite"))

    seed, incoming = _batches(change)
    if empty:
        incoming = incoming.slice(0, 0)

    database.add_records(_PATH, seed, record_id_column=_KEY, flush=True)
    stored = database.get_all_records(_PATH, record_id_column=_KEY)
    assert stored is not None
    preview = None
    preview_error = None
    try:
        preview = database.preview_appended_rows(
            _PATH, stored, incoming, record_id_column=_KEY
        )
    except Exception as exc:  # noqa: BLE001  # compare the exact public exception class
        preview_error = type(exc)

    untouched = database.get_all_records(_PATH, record_id_column=_KEY)
    assert untouched is not None and untouched.equals(stored, check_metadata=True)

    append_error = None
    try:
        database.add_records(_PATH, incoming, record_id_column=_KEY, flush=True)
    except Exception as exc:  # noqa: BLE001  # compare the exact public exception class
        append_error = type(exc)

    if backend == "connector" and change == "typed null" and not empty:
        # SQLite enforces this constraint in the INSERT itself. Preview defers
        # instead of substituting its own error for the connector's actual error.
        assert preview is None and preview_error is None
        assert append_error is sqlite3.IntegrityError
        return

    assert preview_error is append_error
    if append_error is None:
        assert preview is not None
        actual = database.get_all_records(_PATH, record_id_column=_KEY)
        assert actual is not None
        assert preview.sort_by(_KEY).to_pylist() == actual.sort_by(_KEY).to_pylist()
        if backend != "delta":
            assert preview.schema.equals(actual.schema, check_metadata=True)
