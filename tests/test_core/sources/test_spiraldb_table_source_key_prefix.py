"""Exact restrictions across a gap in a keyed SpiralDB table (ITL-2266)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from itertools import product
from pathlib import Path
from typing import cast

import pyarrow as pa
import pytest

from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition, cols
from tests.test_databases import fake_spiral_sdk as fake

_PROJECT = "prefix-sample"
_PARTS = ("k1", "k2", "k3", "k4")
_KEYS = list(product(range(5), range(5), range(5), range(4)))
_WANTED = [key for i, key in enumerate(_KEYS) if i % 5 != 4]


@pytest.fixture
def project(tmp_path: Path) -> Iterable[fake.ExternalProject]:
    """Install the fake SDK for a synthetic keyed table."""
    with fake.install(tmp_path / "spiral"):
        yield fake.ExternalProject(_PROJECT)


def _source(
    project: fake.ExternalProject,
    columns: Sequence[str],
    keys: Sequence[str],
    rows: Iterable[tuple[int, ...]],
) -> SpiralDBTableSource:
    """Write the rows with an integer payload that identifies each input row."""
    values = [
        dict(zip(columns, row, strict=True), payload=i) for i, row in enumerate(rows)
    ]
    table = pa.Table.from_pylist(values)
    key_schema = pa.schema([(key, pa.int64()) for key in keys])
    project.create_table("default.example", key_schema=key_schema).write(table)
    fake.migrate(_PROJECT, {"example": table.schema})
    return SpiralDBTableSource(_PROJECT, "example", tag_only_columns=True)


def _check_reads(
    source: SpiralDBTableSource,
    prefixes: Iterable[tuple[int, ...]],
    range_rows: int,
    transferred: int,
    expected: Iterable[int],
) -> None:
    """Check the exact payloads and the SDK scan plan on both read paths."""

    async def collect() -> list[int]:
        return [
            cast("int", data.as_dict()["payload"])
            async for _, data in source.async_iter_data()
        ]

    fake.scan_log.clear()
    sync = [cast("int", value) for value in source.as_table()["payload"].to_pylist()]
    asynchronous = asyncio.run(collect())
    assert sorted(sync) == sorted(expected)
    assert asynchronous == sync

    assert len(fake.scan_log) == 2
    points = sorted(prefixes)
    for scan in fake.scan_log:
        assert scan.key_ranges is not None
        actual: list[tuple[int, ...]] = []
        for interval in scan.key_ranges:
            assert interval.start is not None
            assert interval.start == interval.end and interval.start.inclusive
            actual.append(
                tuple(cast("int", literal.value) for literal in interval.start.values)
            )
        assert actual == points
        assert scan.range_rows == range_rows
        assert scan.rows_read == transferred


@pytest.mark.parametrize("reverse", [False, True], ids=["given", "reordered"])
def test_tuple_membership_spanning_a_gap(
    project: fake.ExternalProject, reverse: bool
) -> None:
    """Several tuple members can share a range but still need an exact match."""
    columns = ("h", *_PARTS, "ts", "unit")
    parts = _PARTS[::-1] if reverse else _PARTS
    keys = ("h", *parts, "ts", "unit")
    rows = [
        (h, *key, ts, unit)
        for h, key, ts, unit in product(range(2), _KEYS, range(2), range(3))
    ]
    wanted = {(*key, i % 2) for i, key in enumerate(_WANTED)}
    wanted.update((*key, 2) for key in _WANTED[::2])
    source = _source(project, columns, keys, rows).where(
        cols(*_PARTS, "unit").is_in(wanted), h=1
    )
    expected = [
        i
        for i, (h, *key, _ts, unit) in enumerate(rows)
        if h == 1 and (*key, unit) in wanted
    ]
    points = ((1, *(key[::-1] if reverse else key)) for key in _WANTED)
    _check_reads(source, points, 2400, 2400, expected)


@pytest.mark.parametrize("reverse", [False, True], ids=["given", "reordered"])
@pytest.mark.parametrize("use_tuples", [True, False], ids=["tuples", "equalities"])
def test_key_prefix_with_a_later_equality(
    project: fake.ExternalProject, reverse: bool, use_tuples: bool
) -> None:
    """A later equality must hold but must leave the free key column unrestricted."""
    columns = ("g1", "g2", *_PARTS, "ch", "atlas", "label")
    groups = (1, 0)
    prefix = columns[:6]
    keys = (*prefix[::-1], *columns[6:]) if reverse else columns
    rows = [
        (g1, g2, *key, ch, atlas, 0)
        for g1, g2, key, ch, atlas in product(
            range(2), range(2), _KEYS, range(2), range(2)
        )
    ]
    wanted = set(_WANTED if use_tuples else _WANTED[-1:])
    key_condition = (
        cols(*_PARTS).is_in(wanted)
        if use_tuples
        else Condition.of(**dict(zip(_PARTS, _WANTED[-1], strict=True)))
    )
    source = _source(project, columns, keys, rows).where(
        key_condition, g1=groups[0], g2=groups[1], atlas=1
    )
    expected = [
        i
        for i, (g1, g2, *key, _ch, atlas, _label) in enumerate(rows)
        if (g1, g2) == groups and tuple(key) in wanted and atlas == 1
    ]
    points = [(*groups, *key) for key in wanted]
    if reverse:
        points = [point[::-1] for point in points]
    _check_reads(source, points, 4 * len(wanted), 2 * len(wanted), expected)


@pytest.mark.parametrize("keys", [("a", "b", "c"), ("c", "b", "a")])
def test_scalar_equalities_separated_by_a_free_key(
    project: fake.ExternalProject, keys: tuple[str, ...]
) -> None:
    """The first equality prunes the scan even when the last key has an equality."""
    rows = list(product(range(2), range(3), (1, 2)))
    source = _source(project, ("a", "b", "c"), keys, rows).where(c=2, a=1)
    expected = [i for i, (a, _, c) in enumerate(rows) if a == 1 and c == 2]
    _check_reads(source, [(1 if keys[0] == "a" else 2,)], 6, 3, expected)
