"""PROTOTYPE (ITL-1776, local only): a select directly on a SpiralDB source reads only
the columns it keeps, and gives the rows and hashes of the whole read plus the select."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.core.sources import spiraldb_table_source as source_module
from orcapod.databases import spiraldb_connector as connector_module
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition
from tests.test_databases import fake_spiral_sdk as fake

_WRITTEN = pa.schema(
    [
        pa.field("unit", pa.large_string(), False),
        pa.field("t", pa.int64(), False),
        pa.field("x", pa.float64(), False),
        pa.field("y", pa.int32()),
        pa.field("blob", pa.large_binary()),
    ]
)


def _rows() -> pa.Table:
    return pa.Table.from_pylist(
        [
            {"unit": u, "t": t, "x": t * 0.5, "y": t, "blob": bytes(50) + bytes([t])}
            for u in ("u2", "u1")
            for t in (3, 1, 2)
        ],
        schema=_WRITTEN,
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table(
            "default.wide", key_schema=[_WRITTEN.field("unit"), _WRITTEN.field("t")]
        ).write(_rows())
        fake.migrate("p", {"wide": _WRITTEN})
        yield made


def _whole(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        source_module.SpiralDBTableSource, "read_data_columns", lambda self, c: None
    )


def _without_meta(table: pa.Table) -> pa.Table:
    # Meta columns and a function output's token hold a random result id or a time.
    return table.drop_columns(
        [c for c in table.column_names if c.startswith("__") or c == "_source_z"]
    )


def _scanned() -> list[list[str] | None]:
    return [r.columns for r in fake.scan_log + fake.count_log]


SHAPES: list[tuple[str, dict[str, Any], Any]] = [
    ("select_data", {}, lambda s: s.select_data_columns(["y", "x"])),
    ("select_data_one", {}, lambda s: s.select_data_columns("x")),
    ("select_columns", {}, lambda s: s.select_columns(["t", "x", "y"])),
    (
        "data_tags",
        {"tag_only_columns": ["unit"]},
        lambda s: s.select_data_columns(["x"]),
    ),
    (
        "where_limit",
        {"where": Condition.of(unit="u1"), "limit": 2},
        lambda s: s.select_data_columns(["x"]),
    ),
    (
        "where_unselected",
        {"where": Condition.of(y=2)},
        lambda s: s.select_data_columns(["x"]),
    ),
    (
        "tags_as_data",
        {"tag_only_columns": True, "tags_as_data": {"t": "t_copy"}},
        lambda s: s.select_data_columns(["t_copy", "x"]),
    ),
]


@pytest.mark.parametrize("shape", SHAPES, ids=[s[0] for s in SHAPES])
def test_projected_select_equals_whole_read_then_select(
    project: Any, monkeypatch: pytest.MonkeyPatch, shape: Any
) -> None:
    _, kwargs, apply = shape
    kwargs = {"tag_only_columns": True, **kwargs}
    fake.scan_log.clear()
    fake.count_log.clear()
    projected = apply(SpiralDBTableSource("p", "wide", **kwargs))
    got = projected.as_table(all_info=True)
    got_hashes = (projected.content_hash(), projected.pipeline_hash())
    got_keys = projected.keys()
    assert all(c is None or "blob" not in c for c in _scanned())
    assert any(c is not None and len(c) < 5 for c in _scanned())
    with monkeypatch.context() as m:
        _whole(m)
        fake.scan_log.clear()
        whole = apply(SpiralDBTableSource("p", "wide", **kwargs))
        expected = whole.as_table(all_info=True)
        assert any(c is None for c in _scanned())
        assert (whole.content_hash(), whole.pipeline_hash()) == got_hashes
        assert whole.keys() == got_keys
    assert got.schema.equals(expected.schema, check_metadata=True)
    assert got.equals(expected)


def test_a_function_pod_reads_only_its_parameters(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    @function_pod(output_keys="z")
    def double(x: float) -> float:
        return 2 * x

    fake.scan_log.clear()
    fake.count_log.clear()
    got = double.pod(SpiralDBTableSource("p", "wide", tag_only_columns=True))
    table = _without_meta(got.as_table(all_info=True))
    assert [sorted(c) for c in _scanned() if c and len(c) > 1] == [["t", "unit", "x"]]
    with monkeypatch.context() as m:
        _whole(m)
        whole = double.pod(SpiralDBTableSource("p", "wide", tag_only_columns=True))
        assert _without_meta(whole.as_table(all_info=True)).equals(table)
        assert whole.content_hash() == got.content_hash()
