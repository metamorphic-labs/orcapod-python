"""Committed and pending rows are visible through the same database views."""

from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
from orcapod.databases.sqlite_connector import SQLiteConnector
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

PATH = ("records",)


@pytest.fixture(params=["memory", "delta", "sqlite"])
def database(request: pytest.FixtureRequest, tmp_path: Path) -> ArrowDatabaseProtocol:
    """Open a database with public pending-batch support."""
    if request.param == "memory":
        return InMemoryArrowDatabase()
    if request.param == "delta":
        return DeltaTableDatabase(tmp_path)
    return ConnectorArrowDatabase(SQLiteConnector(tmp_path / "records.sqlite"))


def _rows(ids: list[bytes], values: list[int]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.large_binary()),
            "value": values,
            "group": [value < 30 for value in values],
        }
    )


def _values(rows: pa.Table | None) -> list[Any] | None:
    return None if rows is None else sorted(rows["value"].to_pylist())


def test_lookups_combine_committed_and_pending_rows(
    database: ArrowDatabaseProtocol,
) -> None:
    """All lookups agree across views before and after pending rows are flushed."""
    reader, writer = database.at("scope"), database.at("scope")
    writer.add_records(PATH, _rows([b"a", b"b"], [10, 20]), flush=True)
    assert _values(reader.get_all_records(PATH)) == [10, 20]
    writer.add_records(PATH, _rows([b"c", b"d"], [10, 30]))

    for _ in range(2):
        for db in (reader, writer):
            assert _values(db.get_all_records(PATH)) == [10, 10, 20, 30]
            assert _values(db.get_record_by_id(PATH, b"d")) == [30]
            assert _values(db.get_records_by_ids(PATH, [b"c", b"missing"])) == [10]
            for ids in ([b"b", b"d"], [b"d", b"b"]):
                assert _values(db.get_records_by_ids(PATH, ids)) == [20, 30]
            for value, expected in ((10, [10, 10]), (20, [20]), (30, [30]), (90, None)):
                constraints = [("value", value), ("group", value < 30)]
                for predicates in (constraints, list(reversed(constraints))):
                    assert (
                        _values(
                            db.get_records_with_column_value(PATH, dict(predicates))
                        )
                        == expected
                    )
            assert (
                db.get_records_with_column_value(PATH, {"value": 10, "group": False})
                is None
            )
        writer.flush()
