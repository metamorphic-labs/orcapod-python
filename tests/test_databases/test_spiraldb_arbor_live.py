"""``SpiralDBArborConnector`` against the service, on throwaway arbor tables (ITL-1904).

Set ``SPIRAL_INTEGRATION_TESTS=1`` and ``SPIRAL_PROJECT_ID`` (a throwaway project the
signed-in identity may write to) to opt in. Each test creates its tables under
``orcapod_arbor_test_<random>`` names and drops every one it created when it ends. The
fake's rules (``fake_spiral_arbor.RULES``) are checked here against the service.
"""

from __future__ import annotations

import datetime as dt
import os
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases.spiraldb_arbor.connector import SpiralDBArborConnector
from orcapod.errors import SpiralDBArborTableNotFoundError
from orcapod.types import Condition
from orcapod.types.condition import col

_PROJECT = os.environ.get("SPIRAL_PROJECT_ID", "")
pytestmark = pytest.mark.skipif(
    os.environ.get("SPIRAL_INTEGRATION_TESTS") != "1" or not _PROJECT,
    reason="Set the SpiralDB integration project",
)
UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 9, tzinfo=UTC)

Create = Callable[[pa.Table], str]


def _rows() -> pa.Table:
    return pa.table(
        {
            "unit": pa.array(["u2", "u1", "u2", "u1"], pa.large_string()),
            "trial": pa.array([2, 1, 1, 2], pa.int64()),
            "half": pa.array([1.5, 2.0, 1.5, 0.5], pa.float16()),
            "tags": pa.array([["a"], [], ["b", "c"], None]),
            "at": pa.array(
                [T0 + dt.timedelta(seconds=k) for k in range(4)],
                pa.timestamp("us", tz="UTC"),
            ),
        },
        schema=pa.schema(
            [
                pa.field("unit", pa.large_string(), nullable=False),
                pa.field("trial", pa.int64(), nullable=False),
                pa.field("half", pa.float16()),
                pa.field(
                    "tags",
                    pa.large_list(pa.field("item", pa.large_string(), nullable=False)),
                ),
                pa.field("at", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )


@pytest.fixture
def sdk_project() -> Any:  # pyright: ignore[reportExplicitAny]  # spiral-sdk's Project
    import spiral  # pyright: ignore[reportMissingImports]  # spiral is an optional extra

    return spiral.Client().project(_PROJECT)


@pytest.fixture
def create(sdk_project: Any) -> Iterator[Create]:  # pyright: ignore[reportExplicitAny]
    """Create throwaway tables; drop, in one commit, every one still bound at the end."""
    made: list[str] = []

    def make(rows: pa.Table) -> str:
        name = f"orcapod_arbor_test_{uuid.uuid4().hex}"
        table = sdk_project.write_table(rows)
        commit = sdk_project.branch("main").commit(f"orcapod test: create {name}")
        commit.create_table(name, table)
        commit.publish()
        made.append(name)
        return name

    yield make
    if made:
        head = sdk_project.branch("main")
        commit = head.commit("orcapod test: drop test tables")
        for name in made:
            try:
                commit.drop_table(head.table(name))
            except Exception:  # noqa: BLE001  # already dropped by the test
                continue
        commit.publish()


@pytest.fixture
def connector() -> Iterator[SpiralDBArborConnector]:
    with SpiralDBArborConnector(_PROJECT) as made:
        yield made


def _read(connector: SpiralDBArborConnector, name: str, **kwargs: Any) -> pa.Table:  # pyright: ignore[reportExplicitAny]
    table = connector.lookup_table(name)
    batches = list(table.scan_batches(**kwargs))
    return (
        pa.Table.from_batches(batches)
        if batches
        else table.arrow_schema().empty_table()
    )


def test_a_table_reads_back_presented_with_its_flags(
    create: Create, connector: SpiralDBArborConnector
) -> None:
    name = create(_rows())
    table = connector.lookup_table(name)
    assert table.arrow_schema() == _rows().schema
    assert table.stored_schema().field("unit").type == pa.string()
    assert _read(connector, name).equals(_rows())
    assert table.count_rows() == 4
    assert table.count_rows(at_most=2) == 2


@pytest.mark.parametrize(
    "where",
    [
        Condition.of(unit="u2", trial=1),
        Condition.of(trial=1, unit="u2"),
        (col("at") >= T0 + dt.timedelta(seconds=2)) & (col("trial") < 2),
        col("unit").is_in(["u2", "x"]) & (col("trial") == 1),
        Condition.of(half=1.5, trial=1),
    ],
)
def test_conditions_select_the_same_rows_as_on_the_fake(
    create: Create, connector: SpiralDBArborConnector, where: Condition
) -> None:
    name = create(_rows())
    read = _read(connector, name, where=where, columns=["trial", "unit"])
    assert read.to_pylist() == [{"unit": "u2", "trial": 1}]


def test_a_handle_keeps_its_version_and_a_new_lookup_sees_the_next(
    create: Create,
    connector: SpiralDBArborConnector,
    sdk_project: Any,  # pyright: ignore[reportExplicitAny]
) -> None:
    name = create(_rows())
    old = connector.lookup_table(name)
    head = sdk_project.branch("main")
    commit = head.commit("orcapod test: append")
    commit.update_table(head.table(name).append(_rows().slice(0, 1)))
    commit.publish()
    new = connector.lookup_table(name)
    assert (old.table_id, old.count_rows()) == (new.table_id, 4)
    assert new.count_rows() == 5
    assert old.version != new.version
    assert _read(connector, name).column("unit").to_pylist() == [
        "u2",
        "u1",
        "u2",
        "u1",
        "u2",
    ]


def test_a_missing_table_is_named(connector: SpiralDBArborConnector) -> None:
    with pytest.raises(SpiralDBArborTableNotFoundError):
        connector.lookup_table(f"orcapod_arbor_test_missing_{uuid.uuid4().hex}")


def test_a_source_reads_restricts_and_follows_new_versions(
    create: Create,
    sdk_project: Any,  # pyright: ignore[reportExplicitAny]
) -> None:
    from orcapod.sources import SpiralDBTableSource

    name = create(_rows())
    with SpiralDBTableSource(
        _PROJECT,
        name,
        backend="arbor",
        record_id_columns=["unit", "trial"],
        tag_only_columns=True,
    ) as source:
        assert source.source_id == (
            f"spiraldb_table_v1:{_PROJECT}/{name}@{source.table_id}"
        )
        assert source.as_table().column("unit").to_pylist() == ["u2", "u1", "u2", "u1"]
        restricted = source.where(unit="u1")
        try:
            assert restricted.as_table().column("trial").to_pylist() == [1, 2]
        finally:
            restricted.close()
        assert source.check_for_new_data() is False
        head = sdk_project.branch("main")
        commit = head.commit("orcapod test: append")
        more = (
            _rows()
            .slice(0, 1)
            .set_column(1, pa.field("trial", pa.int64(), nullable=False), pa.array([9]))
        )
        commit.update_table(head.table(name).append(more))
        commit.publish()
        assert source.as_table().num_rows == 4
        assert source.check_for_new_data() is True
        assert source.as_table().num_rows == 5


# CodeRabbit on #741 (the probe compared types only): nanoseconds read back exactly.
def test_nanosecond_timestamps_read_back_to_the_nanosecond(
    create: Create, connector: SpiralDBArborConnector
) -> None:
    counts = [1_765_238_400_123_456_789, -1, 999]  # each with a sub-microsecond part
    rows = pa.table(
        {
            "k": pa.array(["a", "b", "c"], pa.large_string()),
            "t": pa.array(counts, pa.timestamp("ns")),
            "z": pa.array(counts, pa.timestamp("ns", tz="UTC")),
        }
    )
    name = create(rows)
    read = _read(connector, name)
    for column in ("t", "z"):
        assert read.schema.field(column).type == rows.schema.field(column).type
        assert read.column(column).cast(pa.int64()).to_pylist() == counts
