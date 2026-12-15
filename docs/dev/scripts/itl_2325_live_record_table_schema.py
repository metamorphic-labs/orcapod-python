"""Live check of ``SpiralDBKeyedConnector.record_table_schema`` (ITL-2325).

Creates a throwaway keyed table in a new dataset of a test project (through
``SpiralDBTableSource.create``, which records its schema), adds a nullable column to it
with spiral-sdk directly, checks that opening it is refused, records the schema again,
checks that it reads, and drops the table and the dataset's schema table.

Uses the sign-in spiral-sdk finds in the environment. Writes only to the project given.

    uv run --extra spiraldb python docs/dev/scripts/itl_2325_live_record_table_schema.py <project>
"""

from __future__ import annotations

import importlib
import sys
import urllib.parse
import uuid
import warnings

import pyarrow as pa

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import schema_table as st
from orcapod.databases.spiraldb_keyed.connector import (
    _http_drop_keyed_table,  # pyright: ignore[reportPrivateUsage]  # cleanup only
    _open_keyed_table,  # pyright: ignore[reportPrivateUsage]  # cleanup only
    _service_address,  # pyright: ignore[reportPrivateUsage]  # cleanup only
)
from orcapod.errors import TableSchemaError
from orcapod.sources import SpiralDBTableSource


def main(project: str) -> None:
    """Run the check against ``project``."""
    # Not a static import: the spiraldb extra is optional, and the type check runs
    # without it.
    sp = importlib.import_module("spiral")

    warnings.filterwarnings("ignore", "Keyed tables are deprecated")
    dataset = f"itl_2325_{uuid.uuid4().hex[:12]}"
    print("dataset:", dataset)
    seed = pa.table(
        {"k": ["a", "b"], "v": pa.array([1, 2], pa.int64())},
        schema=pa.schema(
            [
                pa.field("k", pa.large_string(), False),
                pa.field("v", pa.int64(), False),
            ]
        ),
    )
    client = sp.Client()
    try:
        source = SpiralDBTableSource.create(
            project, "units", rows=seed, primary_key=["k"], dataset=dataset
        )
        print("created; schema:", source.as_table().select(["k", "v"]).schema)
        source.close()

        # Another program adds a nullable column with the SDK.
        handle = client.keyed_table(project, dataset, "units")
        handle.append(pa.table({"k": ["a", "b"], "note": ["x", None]}))
        reported = client.keyed_table(project, dataset, "units").schema()
        print("SDK reports:", reported)

        with SpiralDBKeyedConnector(project, dataset) as connector:
            try:
                connector.get_arrow_schema("units")
                raise AssertionError("the changed table was opened")
            except TableSchemaError as exc:
                print("open refused:", exc)
            before = connector.record_table_schema("units")
            print("recorded added columns:", before)
            assert before == ["note"], before
            assert connector.record_table_schema("units") == [], "not a no-op"
            print("second call: no-op")
        with SpiralDBKeyedConnector(project, dataset) as fresh:
            schema = fresh.get_arrow_schema("units")
            print("reads with:", schema)
            assert not schema.field("v").nullable and schema.field("note").nullable
        reread = SpiralDBTableSource(project, "units", dataset=dataset)
        rows = sorted(reread.as_table().select(["k", "v", "note"]).to_pylist(), key=str)
        print("rows:", rows)
        assert rows == [
            {"k": "a", "v": 1, "note": "x"},
            {"k": "b", "v": 2, "note": None},
        ]
        reread.close()
        print("LIVE CHECK PASSED")
    finally:
        token = client._native.access_token()  # pyright: ignore[reportPrivateUsage]
        address = _service_address(client)
        for name in ("units", st.SCHEMA_TABLE):
            table = _open_keyed_table(client, project, dataset, name)
            if table is None:
                continue
            table_id = urllib.parse.quote(str(table.resource_id), safe="")
            _http_drop_keyed_table(f"{address}/v1/tables/{table_id}", token)
            assert _open_keyed_table(client, project, dataset, name) is None
            print("dropped:", name)


if __name__ == "__main__":
    main(sys.argv[1])
