"""Compare keyed scans with filtering on a configured throwaway table.

Set ``SPIRAL_INTEGRATION_TESTS=1``, ``SPIRAL_PROJECT_ID`` and
``ORCAPOD_SPIRAL_KEY_RANGES_TABLE`` to opt into this write test. The configured
legacy keyed table must be pre-provisioned and empty. The test deletes its rows
after the run.
For the timestamp cases, also configure empty, pre-provisioned legacy tables
through ``ORCAPOD_SPIRAL_NAIVE_KEY_TABLE`` and ``ORCAPOD_SPIRAL_ZONED_KEY_TABLE``.
Set ``ORCAPOD_SPIRAL_DATE_KEY_TABLE`` for the pre-provisioned date fixture.
"""

from __future__ import annotations

import datetime as dt
import os
from contextlib import contextmanager
from itertools import product
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest

from orcapod import col
from orcapod.databases.spiraldb_keyed.connector import _open_keyed_table, sp
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition

if TYPE_CHECKING:
    from collections.abc import Iterator

_PROJECT = os.environ.get("SPIRAL_PROJECT_ID", "")
_TABLE = os.environ.get("ORCAPOD_SPIRAL_KEY_RANGES_TABLE", "")
pytestmark = pytest.mark.skipif(
    os.environ.get("SPIRAL_INTEGRATION_TESTS") != "1" or not _PROJECT,
    reason="Set the SpiralDB integration project",
)

_KEYS = pa.schema(
    [
        pa.field("region", pa.string(), nullable=False),
        pa.field("stream", pa.int64(), nullable=False),
        pa.field("tick", pa.int64(), nullable=False),
        pa.field("seq", pa.uint64(), nullable=False),
    ]
)


@pytest.fixture(scope="module")
def seeded_table() -> Iterator[Any]:
    """Write boundary rows and remove only those keys after the test."""
    client, table = _preprovisioned_table(_TABLE, "ORCAPOD_SPIRAL_KEY_RANGES_TABLE")
    keys = pa.Table.from_pylist(
        [
            dict(zip(_KEYS.names, key, strict=True))
            for key in product(
                ("", "x", "x\x00", "xa", "é"),
                (-3, 0, 3),
                (-(2**63), -9, -1, 0, 1, 5, 2**63 - 1),
                (0, 2**63, 2**64 - 1),
            )
        ],
        schema=_KEYS,
    )
    with _seed(client, _TABLE, table, keys) as seeded:
        yield seeded


def _preprovisioned_table(name: str, variable: str) -> tuple[Any, Any]:
    """Open an existing fixture or skip if it has not been provisioned."""
    reason = f"Set {variable} to an empty, pre-provisioned legacy keyed table"
    if not name:
        pytest.skip(reason)
    client = sp.Client()
    table = _open_keyed_table(client, _PROJECT, "default", name)
    if table is None:
        pytest.skip(f"Configured fixture is absent. {reason}")
    return client, table


@contextmanager
def _seed(client: Any, name: str, table: Any, keys: pa.Table) -> Iterator[Any]:
    """Seed an empty table and remove only the seeded keys afterward."""
    assert table.scan(limit=1).to_reader().read_all().num_rows == 0
    try:
        yield table.append(
            keys.append_column("payload", pa.array(range(keys.num_rows)))
        )
    finally:
        current = client.keyed_table(_PROJECT, "default", name)
        writer = current.writer()
        writer.delete_keys(keys)
        cleaned = writer.finish()
        assert cleaned.scan(limit=1).to_reader().read_all().num_rows == 0


@pytest.mark.parametrize(
    "condition",
    [
        pytest.param(Condition.of(region="x"), id="first-key-equality"),
        pytest.param(Condition.of(stream=-3, region="x"), id="two-equalities"),
        pytest.param(
            Condition.of(seq=2**64 - 1, stream=-3, tick=-1, region="x"),
            id="full-key-equality",
        ),
        pytest.param(
            Condition.of(col("tick") > -1, stream=-3, region="x"), id="lower-open"
        ),
        pytest.param(
            Condition.of(col("tick") >= -1, stream=-3, region="x"), id="lower-closed"
        ),
        pytest.param(
            Condition.of(col("tick") < -1, stream=-3, region="x"), id="upper-open"
        ),
        pytest.param(
            Condition.of(col("tick") <= -1, stream=-3, region="x"), id="upper-closed"
        ),
        pytest.param(
            Condition.of(
                col("tick") < 2**63 - 1,
                col("tick") >= -(2**63),
                stream=-3,
                region="x",
            ),
            id="both-bounds-at-extrema",
        ),
        pytest.param(
            Condition.of(col("seq") > 2**63, tick=-1, stream=-3, region="x"),
            id="unsigned-above-signed-maximum",
        ),
        pytest.param(
            Condition.of(
                col("seq") >= 0,
                col("seq") <= 2**64 - 1,
                tick=-1,
                stream=-3,
                region="x",
            ),
            id="unsigned-zero-and-maximum",
        ),
        pytest.param(
            Condition.of(col("seq") < 2**64 - 1, tick=-1, stream=-3, region="x"),
            id="unsigned-open-at-maximum",
        ),
        pytest.param(
            Condition.of(col("tick") > 2**63 - 1, stream=-3, region="x"),
            id="exclusive-signed-maximum",
        ),
    ],
)
def test_live_source_ranges_match_the_filter(
    seeded_table: Any, condition: Condition, monkeypatch: pytest.MonkeyPatch
) -> None:
    _assert_live_range(seeded_table, _TABLE, condition, monkeypatch)


def test_live_restricted_preview_leaves_the_total_unknown(seeded_table: Any) -> None:
    """A restricted preview shows the first rows with an unknown total."""
    source = SpiralDBTableSource(
        _PROJECT, _TABLE, asof=int(seeded_table.version_id), tag_only_columns=True
    ).where(col("tick") >= -9, col("tick") < 5, region="x", stream=-3)

    head = source.head(10)
    assert head.table.num_rows == 10
    assert head.total_rows is None
    assert "first 10 matching rows" in head.header()
    assert head.header().endswith("total not counted")


def _assert_live_range(
    seeded_table: Any,
    name: str,
    condition: Condition,
    monkeypatch: pytest.MonkeyPatch,
    *,
    record_id_columns: tuple[str, ...] | None = None,
) -> None:
    """Assert an actual source scan sends a range and preserves the filter result."""
    calls: list[dict[str, Any]] = []
    keyed_table_type = sp.KeyedTable
    scan = keyed_table_type.scan

    def capture(table: sp.KeyedTable, *args: Any, **kwargs: Any) -> Any:
        if table.resource_id == seeded_table.resource_id:
            calls.append(kwargs)
        return scan(table, *args, **kwargs)

    monkeypatch.setattr(keyed_table_type, "scan", capture)
    restricted = SpiralDBTableSource(
        _PROJECT, name, record_id_columns=record_id_columns, tag_only_columns=True
    ).where(condition)
    actual = restricted.as_table()
    (call,) = calls
    ranges, filter_ = call["key_ranges"], call["filter"]
    assert len(ranges) == 1 and filter_ is not None
    expected = scan(seeded_table, filter=filter_).to_reader().read_all()
    ranged = scan(seeded_table, key_ranges=ranges).to_reader().read_all()
    assert expected.equals(ranged)
    assert actual.select(expected.column_names).cast(expected.schema).equals(expected)


@pytest.mark.parametrize("zoned", [False, True], ids=["naive", "zoned"])
def test_live_microsecond_timestamp_prefix_and_bounds(
    zoned: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    variable = (
        "ORCAPOD_SPIRAL_ZONED_KEY_TABLE" if zoned else "ORCAPOD_SPIRAL_NAIVE_KEY_TABLE"
    )
    name = os.environ.get(variable, "")
    client, table = _preprovisioned_table(name, variable)
    schema = table.schema()
    values = {
        "region": "x",
        "device": "b",
        "part": 1,
        "segment": 7,
        "sequence": 0,
    }
    key_schema = pa.schema([schema.field(key) for key in table.key_columns])
    rows = [
        {**values, "opened": stamp, "tick": tick}
        for stamp, tick in product((-2, -1, 0, 1), (0, 1, 2**63, 2**64 - 1))
    ]
    keys = pa.Table.from_pylist(rows, schema=key_schema)
    before = dt.datetime(1969, 12, 31, 23, 59, 59, 999_999)
    if zoned:
        before = before.replace(tzinfo=dt.timezone.utc).astimezone(
            dt.timezone(dt.timedelta(hours=5))
        )
    prefix_to_tick = {
        field: before if field == "opened" else values[field]
        for field in table.key_columns[: table.key_columns.index("tick")]
    }
    prefix_to_time = {
        field: values[field]
        for field in table.key_columns[: table.key_columns.index("opened")]
    }
    with _seed(client, name, table, keys) as seeded:
        for condition in (
            Condition.of(col("tick") > 0, col("tick") <= 2**64 - 1, prefix_to_tick),
            Condition.of(
                col("opened") > before,
                col("opened") <= before + dt.timedelta(microseconds=1),
                prefix_to_time,
            ),
        ):
            with monkeypatch.context() as case_patch:
                _assert_live_range(seeded, name, condition, case_patch)


def test_live_date_key_ranges_preserve_non_midnight_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = os.environ.get("ORCAPOD_SPIRAL_DATE_KEY_TABLE", "")
    client, table = _preprovisioned_table(name, "ORCAPOD_SPIRAL_DATE_KEY_TABLE")
    schema = table.schema()
    key_schema = pa.schema([schema.field(key) for key in table.key_columns])
    rows = [
        {"region": "x", "day": day, "millis": millis, "tick": tick}
        for day, millis, tick in product((-1, 0, 1), (-1, 0, 1), (0, 2**64 - 1))
    ]
    keys = pa.Table.from_pylist(rows, schema=key_schema)
    epoch = dt.date(1970, 1, 1)
    with _seed(client, name, table, keys) as seeded:
        for condition in (
            Condition.of(col("day") > epoch, region="x"),
            Condition.of(col("millis") <= epoch, region="x", day=epoch),
            Condition.of(col("tick") > 0, region="x", day=epoch, millis=epoch),
        ):
            with monkeypatch.context() as case_patch:
                _assert_live_range(
                    seeded, name, condition, case_patch, record_id_columns=("payload",)
                )
