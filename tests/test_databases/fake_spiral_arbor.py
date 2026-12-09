"""An in-memory fake of the spiral-sdk arbor surface the arbor connector reads (ITL-1904).

Each rule of ``RULES`` was measured on the service with spiral-sdk 0.16.80 on 2026-12-03 and
2026-12-09 (``docs/dev/specs/itl-1904-arbor-design-delta.md``); its name is cited where it is
applied. Scan expressions are the keyed fake's (``fake_spiral_sdk``): the same literal
types and the same comparisons (``scan-literal``, ``float-order``).
"""

from __future__ import annotations

import itertools
import types
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any, cast
from unittest.mock import patch

import pyarrow as pa

from tests.test_databases import fake_spiral_sdk as keyed_fake

RULES = {
    "missing": "a name bound to no table: SpiralError 'resource not found: <name>'",
    "plain": "strings, binaries and lists are stored and read in their plain variants",
    "metadata": "schema and field metadata are dropped; Table.schema() gives every field, "
    "at every depth, a 'spiral:field_id'; a scan's batches carry no metadata",
    "flags": "nullability is kept at every depth",
    "scan-literal": "a scan literal must have exactly the stored type",
    "float-order": "floats compare in a total order: 0.0 is not -0.0, NaN equals NaN and "
    "is above every number",
    "order": "a scan returns rows in append order, in batches of batch_rows",
    "version": "a table is an exact version: appending makes a new version and leaves "
    "the old one readable",
    "recreate": "a table created again under a dropped name is a new resource",
}

SpiralError = keyed_fake.SpiralError


def _plain_type(arrow_type: pa.DataType) -> pa.DataType:
    """Return ``arrow_type`` as arbor stores it (``plain``), keeping every flag."""
    if pa.types.is_large_string(arrow_type):
        return pa.string()
    if pa.types.is_large_binary(arrow_type):
        return pa.binary()
    if pa.types.is_large_list(arrow_type) or pa.types.is_list(arrow_type):
        item = cast("pa.ListType[Any]", arrow_type).value_field
        return pa.list_(item.with_type(_plain_type(item.type)).remove_metadata())
    if pa.types.is_fixed_size_list(arrow_type):
        fixed = cast("pa.FixedSizeListType[Any]", arrow_type)
        item = fixed.value_field
        return pa.list_(
            item.with_type(_plain_type(item.type)).remove_metadata(), fixed.list_size
        )
    if pa.types.is_struct(arrow_type):
        struct = cast(pa.StructType, arrow_type)
        return pa.struct(
            [
                struct.field(i)
                .with_type(_plain_type(struct.field(i).type))
                .remove_metadata()
                for i in range(struct.num_fields)
            ]
        )
    if isinstance(arrow_type, pa.ExtensionType):
        return _plain_type(arrow_type.storage_type)
    return arrow_type


def _plain(rows: pa.Table) -> pa.Table:
    """Return ``rows`` as arbor stores them (``plain``, ``metadata``, ``flags``)."""
    schema = pa.schema(
        [
            pa.field(f.name, _plain_type(f.type), nullable=f.nullable)
            for f in rows.schema
        ]
    )
    columns = [
        column.cast(field.type) if column.type != field.type else column
        for column, field in zip(rows.columns, schema)
    ]
    return pa.Table.from_arrays(columns, schema=schema)


def _with_field_ids(schema: pa.Schema) -> pa.Schema:
    """Return ``schema`` as ``Table.schema()`` gives it (``metadata``)."""
    counter = itertools.count(1)

    def mark(field: pa.Field[Any]) -> pa.Field[Any]:
        arrow_type = field.type
        if pa.types.is_struct(arrow_type):
            struct = cast(pa.StructType, arrow_type)
            arrow_type = pa.struct(
                [mark(struct.field(i)) for i in range(struct.num_fields)]
            )
        elif pa.types.is_fixed_size_list(arrow_type):
            fixed = cast("pa.FixedSizeListType[Any]", arrow_type)
            arrow_type = pa.list_(mark(fixed.value_field), fixed.list_size)
        elif pa.types.is_list(arrow_type):
            arrow_type = pa.list_(
                mark(cast("pa.ListType[Any]", arrow_type).value_field)
            )
        field_id = f"00000000-0000-0000-0000-{next(counter):012d}"
        return pa.field(
            field.name,
            arrow_type,
            nullable=field.nullable,
            metadata={b"spiral:field_id": field_id.encode()},
        )

    return pa.schema([mark(f) for f in schema])


class FakeReader:
    """Stands in for ``Scan.to_reader()``: batches of the scanned rows, closable."""

    def __init__(self, rows: pa.Table, batch_rows: int | None) -> None:
        self._batches = iter(rows.to_batches(max_chunksize=batch_rows or 1024))
        self.closed = False

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        return self

    def __next__(self) -> pa.RecordBatch:
        if self.closed:
            raise StopIteration
        return next(self._batches)

    def close(self) -> None:
        self.closed = True


class FakeScan:
    """Stands in for ``Scan``."""

    def __init__(self, rows: pa.Table, batch_rows: int | None) -> None:
        self._rows = rows
        self._batch_rows = batch_rows

    def to_reader(self) -> FakeReader:
        return FakeReader(self._rows, self._batch_rows)


class FakeArborTable:
    """Stands in for an arbor ``Table``: one exact version (``version``)."""

    def __init__(self, resource_id: str, version_id: str, rows: pa.Table) -> None:
        self.resource_id = resource_id
        self.version_id = version_id
        self._rows = rows
        self.scans: list[dict[str, Any]] = []

    def schema(self) -> pa.Schema:
        return _with_field_ids(self._rows.schema)

    def scan(
        self,
        columns: Sequence[str] | None = None,
        *,
        filter: keyed_fake.FakePredicate | None = None,
        limit: int | None = None,
        batch_rows: int | None = None,
    ) -> FakeScan:
        self.scans.append(
            {
                "columns": columns,
                "filter": filter,
                "limit": limit,
                "batch_rows": batch_rows,
            }
        )
        rows = self._rows
        if filter is not None:
            rows = rows.filter(keyed_fake._predicate_mask(rows, filter))  # pyright: ignore[reportPrivateUsage]  # the keyed fake's comparisons
        if columns is not None:
            if unknown := [c for c in columns if c not in rows.column_names]:
                raise SpiralError(f"scan of unknown columns {unknown}")
            rows = rows.select(list(columns))
        if limit is not None:
            rows = rows.slice(0, limit)
        return FakeScan(rows, batch_rows)


class FakeArborStore:
    """The tables of every project, by name: each name to its current version."""

    def __init__(self) -> None:
        self.tables: dict[tuple[str, str], FakeArborTable] = {}
        self.opened: list[FakeArborTable] = []

    def create(self, project: str, name: str, rows: pa.Table) -> FakeArborTable:
        """Bind a new table (``recreate``) holding ``rows`` (``plain``)."""
        table = FakeArborTable(str(uuid.uuid4()), uuid.uuid4().hex, _plain(rows))
        self.tables[(project, name)] = table
        return table

    def append(self, project: str, name: str, rows: pa.Table) -> FakeArborTable:
        """Publish a new version of ``name`` with ``rows`` appended (``version``)."""
        current = self.tables[(project, name)]
        appended = pa.concat_tables(
            [current._rows, _plain(rows).cast(current._rows.schema)]  # pyright: ignore[reportPrivateUsage]  # the store owns its tables
        )
        table = FakeArborTable(current.resource_id, uuid.uuid4().hex, appended)
        self.tables[(project, name)] = table
        return table

    def drop(self, project: str, name: str) -> None:
        del self.tables[(project, name)]


STORE = FakeArborStore()


class _FakeBranch:
    def __init__(self, project: str) -> None:
        self._project = project

    def table(self, name: str) -> FakeArborTable:
        found = STORE.tables.get((self._project, name))
        if found is None:
            raise SpiralError(f"resource not found: {name}")  # missing
        STORE.opened.append(found)
        return found


class _FakeProject:
    def __init__(self, project: str) -> None:
        self._project = project

    def branch(self, name: str) -> _FakeBranch:
        assert name == "main", name
        return _FakeBranch(self._project)


class FakeArborClient:
    """Stands in for ``spiral.Client`` on the arbor surface."""

    def __init__(self, *, api_url: str | None = None) -> None:
        self._native = types.SimpleNamespace(api_url=api_url or "https://fake.spiral")

    def project(self, project_id: str) -> _FakeProject:
        return _FakeProject(project_id)


fake_module = types.SimpleNamespace(
    Client=FakeArborClient,
    SpiralError=SpiralError,
    column=keyed_fake.column,
    literal=keyed_fake.literal,
    eq=keyed_fake.eq,
    lt=keyed_fake.lt,
    lte=keyed_fake.lte,
    gt=keyed_fake.gt,
    gte=keyed_fake.gte,
    and_=keyed_fake.and_,
    or_=keyed_fake.or_,
)


@contextmanager
def install() -> Iterator[FakeArborStore]:
    """Route the arbor connector's SpiralDB calls to an empty fake store."""
    STORE.tables.clear()
    STORE.opened.clear()
    with (
        patch("orcapod.databases.spiraldb_keyed.connector.sp", fake_module),
        patch(
            "orcapod.databases.spiraldb_keyed.connector.require_sign_in", lambda: None
        ),
        patch("orcapod.databases.spiral_scan_terms.sp", fake_module),
        patch("orcapod.databases.spiraldb_arbor.connector.sp", fake_module),
        patch("orcapod.databases.spiraldb_arbor.table.sp", fake_module),
    ):
        yield STORE
