"""A column selection directly on a SpiralDB source scans only the columns it keeps
(ITL-1776), and gives exactly the rows, types and hashes of the whole read followed by
the same selection.

The projection is an execution detail: every test compares the projected result with
the whole read (``projected_table`` disabled), on the table and on the identity.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.sources import spiraldb_table_source as source_module
from orcapod.databases import InMemoryArrowDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.sources import SpiralDBTableSource
from orcapod.types import ColumnConfig, Condition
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
_ALL = ["unit", "t", "x", "y", "blob"]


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


def _read_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn the projection off: every source is read whole, as before ITL-1776."""
    monkeypatch.setattr(
        source_module.SpiralDBTableSource,
        "projected_table",
        lambda self, data_columns, *, columns=None: None,
    )


def _clear_logs() -> None:
    fake.scan_log.clear()
    fake.count_log.clear()


def _row_scans() -> list[list[str]]:
    """The columns each row scan requested (``None``, every column, spelled out).

    The fake logs a scan of some columns as a count; a count reads one key column,
    and every projected read here reads at least three.
    """
    scans: list[list[str]] = []
    for record in fake.scan_log + fake.count_log:
        if record.columns is None:
            scans.append(_ALL)
        elif len(record.columns) > 1:
            scans.append(sorted(record.columns))
    return scans


def _counts() -> list[list[str]]:
    """The columns each count requested."""
    return [
        list(r.columns) for r in fake.count_log if r.columns and len(r.columns) == 1
    ]


def _assert_same_table(got: pa.Table, expected: pa.Table) -> None:
    assert got.schema.equals(expected.schema, check_metadata=True)
    assert got.equals(expected)


# (id, source arguments, selection, the columns every row scan must request)
SHAPES: list[tuple[str, dict[str, Any], Callable[[Any], Any], list[str]]] = [
    (
        "select_data_two",
        {},
        lambda s: s.select_data_columns(["y", "x"]),
        ["t", "unit", "x", "y"],
    ),
    (
        "select_data_two_reordered",
        {},
        lambda s: s.select_data_columns(["x", "y"]),
        ["t", "unit", "x", "y"],
    ),
    ("select_data_one", {}, lambda s: s.select_data_columns("x"), ["t", "unit", "x"]),
    (
        "drop_data",
        {},
        lambda s: s.drop_data_columns(["blob", "y"]),
        ["t", "unit", "x"],
    ),
    (
        "select_columns_drops_a_tag",
        {},
        lambda s: s.select_columns(["t", "x", "y"]),
        ["t", "unit", "x", "y"],
    ),
    (
        "drop_columns_tag_and_data",
        {},
        lambda s: s.drop_columns("unit", "blob"),
        ["t", "unit", "x", "y"],
    ),
    (
        "data_tags",
        {"tag_only_columns": ["unit"]},
        lambda s: s.select_data_columns(["x"]),
        ["t", "unit", "x"],
    ),
    (
        "data_tag_selected_away",
        {"tag_only_columns": False},
        lambda s: s.select_data_columns(["unit", "x"]),
        ["t", "unit", "x"],
    ),
    (
        "where_and_limit",
        {"where": Condition.of(unit="u1"), "limit": 2},
        lambda s: s.select_data_columns(["x"]),
        ["t", "unit", "x"],
    ),
    (
        "where_on_an_unselected_column",
        {"where": Condition.of(y=2)},
        lambda s: s.select_data_columns(["x"]),
        ["t", "unit", "x", "y"],
    ),
    (
        "where_matching_no_row",
        {"where": Condition.of(y=99)},
        lambda s: s.select_data_columns(["x"]),
        ["t", "unit", "x", "y"],
    ),
    (
        "key_column_is_data",
        {"tag_columns": ["unit"]},
        lambda s: s.select_data_columns(["x"]),
        ["t", "unit", "x"],
    ),
    (
        "tags_as_data_kept",
        {"tags_as_data": {"t": "t_copy"}},
        lambda s: s.select_data_columns(["t_copy", "x"]),
        ["t", "unit", "x"],
    ),
    (
        "tags_as_data_dropped",
        {"tags_as_data": {"t": "t_copy"}},
        lambda s: s.select_data_columns(["y"]),
        ["t", "unit", "y"],
    ),
]


@pytest.mark.parametrize("shape", SHAPES, ids=[s[0] for s in SHAPES])
def test_a_selection_on_the_source_scans_only_what_it_keeps(
    project: Any, monkeypatch: pytest.MonkeyPatch, shape: Any
) -> None:
    _, given, apply, scanned = shape
    kwargs: dict[str, Any] = {"tag_only_columns": True, **given}
    _clear_logs()
    projected = apply(SpiralDBTableSource("p", "wide", **kwargs))
    got = projected.as_table(all_info=True)
    got_sorted = projected.as_table(columns={"sort_by_tags": True, "source": True})
    assert _row_scans() == [scanned]
    # The cap check counts the rows by one key column, as before.
    counted = _counts()
    with monkeypatch.context() as m:
        _read_whole(m)
        _clear_logs()
        whole = apply(SpiralDBTableSource("p", "wide", **kwargs))
        expected = whole.as_table(all_info=True)
        assert _row_scans() == [_ALL]
        assert _counts() == counted
        _assert_same_table(got, expected)
        _assert_same_table(
            got_sorted, whole.as_table(columns={"sort_by_tags": True, "source": True})
        )
        assert projected.content_hash() == whole.content_hash()
        assert projected.pipeline_hash() == whole.pipeline_hash()
        assert projected.keys() == whole.keys()
        assert projected.output_schema() == whole.output_schema()
        expected_rows = [(t.as_dict(), d.as_dict()) for t, d in whole.iter_data()]
        assert [
            (t.as_dict(), d.as_dict()) for t, d in projected.iter_data()
        ] == expected_rows

    async def collect() -> list[Any]:
        stream = apply(SpiralDBTableSource("p", "wide", **kwargs))
        return [(t.as_dict(), d.as_dict()) async for t, d in stream.async_iter_data()]

    _clear_logs()
    assert asyncio.run(collect()) == expected_rows
    assert _row_scans() == [scanned]


def test_a_selection_of_every_data_column_reads_the_whole_table(project: Any) -> None:
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    assert source.projected_table(["x", "y", "blob"]) is None
    _clear_logs()
    source.select_data_columns(["blob", "x", "y"]).as_table()
    assert _row_scans()
    assert all(scan == _ALL for scan in _row_scans())


def test_the_projected_table_leaves_out_only_unread_data_columns(
    project: Any,
) -> None:
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    config = {"source": True, "system_tags": True, "meta": True, "context": True}
    projected = source.projected_table(["x"], columns=config)
    assert projected is not None
    whole = source.as_table(columns=config)
    _assert_same_table(
        projected, whole.drop_columns(["y", "blob", "_source_y", "_source_blob"])
    )


@pytest.mark.parametrize(
    ("columns", "hash_name"),
    [
        ({"content_hash": True}, "_content_hash"),
        (ColumnConfig(content_hash="row_hash"), "row_hash"),
        ({"all_info": True}, "_content_hash"),
        (ColumnConfig(all_info=True), "_content_hash"),
    ],
    ids=["default_name", "custom_name", "all_info_dict", "all_info_config"],
)
def test_projected_read_preserves_whole_row_content_hashes(
    project: Any, columns: ColumnConfig | dict[str, Any], hash_name: str
) -> None:
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    whole = source.as_table(columns=columns)
    _clear_logs()

    projected = source.projected_table(["x"], columns=columns)
    result = source.as_table(columns=columns) if projected is None else projected

    assert whole.num_rows == 6
    assert result[hash_name].equals(whole[hash_name])
    assert projected is None
    assert _row_scans() == [_ALL]


def test_a_function_pod_reads_only_its_parameters(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    @function_pod(output_keys="z")
    def double(x: float) -> float:
        return 2 * x

    def without_result_ids(table: pa.Table) -> pa.Table:
        # Meta columns and the output's token hold a random result id or a time.
        return table.drop_columns(
            [c for c in table.column_names if c.startswith("__") or c == "_source_z"]
        )

    _clear_logs()
    got = double.pod(SpiralDBTableSource("p", "wide", tag_only_columns=True))
    table = without_result_ids(got.as_table(all_info=True))
    assert _row_scans() == [["t", "unit", "x"]]
    with monkeypatch.context() as m:
        _read_whole(m)
        whole = double.pod(SpiralDBTableSource("p", "wide", tag_only_columns=True))
        _assert_same_table(without_result_ids(whole.as_table(all_info=True)), table)
        assert whole.content_hash() == got.content_hash()
        assert whole.pipeline_hash() == got.pipeline_hash()


def test_head_reads_what_it_read_before(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def heads() -> tuple[str, str, list[Any], list[Any]]:
        _clear_logs()
        source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
        selected = source.select_data_columns(["x"])
        shown = (repr(source.head()), repr(selected.head()))
        return (*shown, list(fake.scan_log), list(fake.count_log))

    got = heads()
    with monkeypatch.context() as m:
        _read_whole(m)
        expected = heads()
    assert got[:2] == expected[:2]
    assert [r.columns for r in got[2]] == [r.columns for r in expected[2]]
    assert [r.columns for r in got[3]] == [r.columns for r in expected[3]]


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_job_scans_only_the_selected_columns_and_gives_the_same_rows(
    project: Any, route: str
) -> None:
    # In a job the orchestrators give the source node its successors' columns
    # (ITL-1798; tests/test_databases/test_spiraldb_job_projection.py).
    def config() -> dict[str, bool]:
        return {"source": True, "system_tags": True, "sort_by_tags": True}

    standalone = (
        SpiralDBTableSource("p", "wide", tag_only_columns=True)
        .select_data_columns(["x"])
        .as_table(columns=config())
    )
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        SpiralDBTableSource("p", "wide", tag_only_columns=True).select_data_columns(
            ["x"], label="selected"
        )
    _clear_logs()
    if route == "sync":
        job.run()
    else:
        asyncio.run(job.run_async())
    assert _row_scans() == [["t", "unit", "x"]]
    # A job node lays out its columns in row order (presentation only).
    in_job = job.nodes["selected"].as_table(columns=config())
    _assert_same_table(in_job.select(standalone.column_names), standalone)
