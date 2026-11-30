"""SpiralDBTableSource reads no rows until asked and then reads them in batches (ITL-186).

Runs against the disk-backed pyspiral fake, whose ``scan_log`` records every scan a source
opens and how many batches were taken from it.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import RowIdentifierError, SourceTooLargeError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.pipeline.serialization import resolve_source_from_config
from orcapod.core.sources import spiraldb_table_source
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk

_PROJECT = "edi-sample"
_KEYS = pa.schema(
    [pa.field("subject_id", pa.string()), pa.field("timestamp", pa.uint64())]
)
_ROWS = 5


def _rows(timestamps: list[int], subject: str = "m1") -> pa.Table:
    """Return all-nullable ``event`` rows for ``timestamps``."""
    table = pa.table(
        {
            "subject_id": [subject] * len(timestamps),
            "timestamp": pa.array(timestamps, pa.uint64()),
            "amplitude": pa.array([t + 0.5 for t in timestamps], pa.float32()),
        }
    )
    return table.cast(pa.schema([pa.field(f.name, f.type, True) for f in table.schema]))


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project holding a 5-row ``event`` table read 2 rows per batch."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 2)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table("default.event", key_schema=_KEYS).write(
            _rows([1, 2, 3, 4, 5])
        )
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        yield project
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()


def _timestamps(source: SpiralDBTableSource) -> list[int]:
    """Return the ``timestamp`` key of every row ``source`` reads, in order."""
    return cast("list[int]", source.as_table().column("timestamp").to_pylist())


def _record_ids(source: SpiralDBTableSource) -> dict[int, bytes]:
    """Return each row's record ID by its ``timestamp`` key."""
    table = source.as_table(all_info=True)
    (column,) = [n for n in table.column_names if n.startswith("_tag_record_id::")]
    timestamps = cast("list[int]", table.column("timestamp").to_pylist())
    record_ids = cast("list[bytes]", table.column(column).to_pylist())
    return dict(zip(timestamps, record_ids, strict=True))


def _streamed(source: SpiralDBTableSource) -> list[tuple[pa.Table, pa.Table]]:
    """Return every ``(tag, data)`` pair ``iter_data`` yields, all columns as tables."""
    return [
        (tag.as_table(all_info=True), data.as_table(all_info=True))
        for tag, data in source.iter_data()
    ]


def _async_streamed(source: SpiralDBTableSource) -> list[tuple[pa.Table, pa.Table]]:
    """Return every ``(tag, data)`` pair ``async_iter_data`` yields, as ``_streamed``."""

    async def collect() -> list[tuple[pa.Table, pa.Table]]:
        """The pairs, all columns as tables."""
        return [
            (tag.as_table(all_info=True), data.as_table(all_info=True))
            async for tag, data in source.async_iter_data()
        ]

    return asyncio.run(collect())


class TestNoRowIsReadUntilAsked:
    """A source reads no rows until they are asked for, then reads in batches."""

    def test_construction_and_identity_read_no_rows(self, project):
        """Building a source and reading its schema, hashes and config scan nothing."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        source.output_schema(all_info=True)
        source.keys(all_info=True)
        source.content_hash()
        source.pipeline_hash()
        source.to_config()
        assert source.row_count_estimate == _ROWS

        assert fake_spiral_sdk.scan_log == []

    def test_iter_data_reads_batches_only_as_rows_are_consumed(self, project):
        """``iter_data`` takes a batch from the scan only as its rows are consumed."""
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=2, tag_only_columns=True
        )
        rows = iter(source.iter_data())

        next(rows)
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [1]

        assert sum(1 for _ in rows) == _ROWS - 1
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [3]

    def test_iter_data_reads_ahead_at_most_batch_rows(self, project):
        """Small scan batches are joined up to ``batch_rows`` rows, read no further.

        The 5 rows come 2 per scan batch: with ``batch_rows=3`` the first row is
        handed on once 2 batches (4 rows) are read, never the third (ITL-1799).
        """
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=3, tag_only_columns=True
        )
        rows = iter(source.iter_data())

        next(rows)
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [2]

        assert sum(1 for _ in rows) == _ROWS - 1
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [3]

    def test_batches_handed_on_hold_at_most_batch_rows(self, project, monkeypatch):
        """Batches handed on hold at most ``batch_rows`` rows, whatever is scanned.

        A scan batch of 4 rows is sliced and its rest handed on alone (a slice
        shares its batch's buffers, so it is never held), then the last row.
        """
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 4)
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=3, tag_only_columns=True
        )

        # About the non-public batching: no public method shows the batch sizes.
        sizes = [s.as_table().num_rows for s in source._batch_streams()]  # pyright: ignore[reportPrivateUsage]

        assert sizes == [3, 1, 1]

    @pytest.mark.parametrize("read", ["sync", "async"])
    def test_the_rest_of_a_sliced_batch_is_handed_on_before_the_next_is_taken(
        self, project, monkeypatch, read
    ):
        """No part of a sliced scan batch waits for the next one (ITL-1799).

        A slice shares its scan batch's buffers, so a held rest would keep the whole
        batch alive while the next is read. 3-row scan batches, ``batch_rows=2``: the
        third row is handed on with only the first batch taken.
        """
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 3)
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=2, tag_only_columns=True
        )
        taken: list[int] = []

        def note(timestamp: object) -> None:
            """Record how many scan batches were taken when row 3 is handed on."""
            if timestamp == 3:
                taken.extend(scan.batches_read for scan in fake_spiral_sdk.scan_log)

        if read == "sync":
            for tag, _ in source.iter_data():
                note(tag.as_dict()["timestamp"])
        else:

            async def consume() -> None:
                """Read every row."""
                async for tag, _ in source.async_iter_data():
                    note(tag.as_dict()["timestamp"])

            asyncio.run(consume())

        assert taken == [1]

    def test_small_scan_batches_are_joined(self, project):
        """Scan batches of 2 rows are handed on as one batch of all 5 (ITL-1799)."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        # About the non-public batching: no public method shows the batch sizes.
        sizes = [s.as_table().num_rows for s in source._batch_streams()]  # pyright: ignore[reportPrivateUsage]

        assert sizes == [5]
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [3]

    @pytest.mark.parametrize("batch_rows", [1, 2, 3, 4, 5, 8_192])
    @pytest.mark.parametrize("scan_batch_rows", [1, 2, 3, 5])
    def test_rows_and_provenance_do_not_depend_on_the_batching(
        self, project, monkeypatch, batch_rows, scan_batch_rows
    ):
        """Every scan and hand-on batch size gives one table, provenance included."""
        reference = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=1, tag_only_columns=True
        )
        expected = reference.as_table(all_info=True)
        expected_rows = _streamed(reference)
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", scan_batch_rows)
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=batch_rows, tag_only_columns=True
        )

        assert source.as_table(all_info=True).equals(expected, check_metadata=True)
        assert _streamed(source) == expected_rows
        assert _async_streamed(source) == expected_rows

    @pytest.mark.parametrize(
        "key_order", [("subject_id", "timestamp"), ("timestamp", "subject_id")]
    )
    @pytest.mark.parametrize(
        "data_order", [("amplitude", "label"), ("label", "amplitude")]
    )
    @pytest.mark.parametrize("tag_only_columns", [True, False])
    @pytest.mark.parametrize(
        ("batch_rows", "scan_batch_rows"), [(3, 2), (4, 3), (8_192, 2)]
    )
    def test_rows_of_several_tags_and_data_do_not_depend_on_the_batching(
        self,
        project,
        monkeypatch,
        key_order,
        data_order,
        tag_only_columns,
        batch_rows,
        scan_batch_rows,
    ):
        """Two key tags and two data columns, in several arrangements and roles.

        Each arrangement is its own table: sync and async rows and the whole table,
        provenance included, are those of one row per batch (ITL-1799).
        """
        fields = {
            "subject_id": pa.field("subject_id", pa.string()),
            "timestamp": pa.field("timestamp", pa.uint64()),
        }
        rows = pa.table(
            {
                "subject_id": ["m1", "m2", "m1", "m2", "m1"],
                "timestamp": pa.array([1, 1, 2, 2, 3], pa.uint64()),
                "amplitude": pa.array([0.5, 1.5, 2.5, 3.5, 4.5], pa.float32()),
                "label": ["a", "b", "c", "d", "e"],
            }
        ).select([*key_order, *data_order])
        rows = rows.cast(
            pa.schema([pa.field(f.name, f.type, True) for f in rows.schema])
        )
        project.create_table(
            "default.wide", key_schema=pa.schema([fields[k] for k in key_order])
        ).write(rows)
        reference = SpiralDBTableSource(
            _PROJECT, "wide", batch_rows=1, tag_only_columns=tag_only_columns
        )
        expected = reference.as_table(all_info=True)
        expected_rows = _streamed(reference)
        assert len(reference.keys()[0]) == 2
        assert len(reference.keys()[1]) >= 2
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", scan_batch_rows)
        source = SpiralDBTableSource(
            _PROJECT, "wide", batch_rows=batch_rows, tag_only_columns=tag_only_columns
        )

        assert source.as_table(all_info=True).equals(expected, check_metadata=True)
        assert _streamed(source) == expected_rows
        assert _async_streamed(source) == expected_rows

    def test_two_batches_are_not_joined_past_the_byte_bound(self, project, monkeypatch):
        """Held rows are handed on before a batch that would take them past the bound.

        The bound is one and a half 2-row scan batches: the first two are not joined,
        the last (1 row) joins the second, and no joined chunk exceeds the bound.
        """
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        checked = source._checked_rows  # pyright: ignore[reportPrivateUsage]
        sizes: list[int] = []

        def record(batch: pa.RecordBatch) -> pa.Table:
            """Check ``batch`` as the source does, recording its size in bytes."""
            rows = checked(batch)
            sizes.append(rows.nbytes)
            return rows

        monkeypatch.setattr(source, "_checked_rows", record)
        list(source._batch_streams())  # pyright: ignore[reportPrivateUsage]
        bound = max(sizes) * 3 // 2
        monkeypatch.setattr(spiraldb_table_source, "_CHUNK_BYTES", bound)
        joined = spiraldb_table_source._joined  # pyright: ignore[reportPrivateUsage]
        joined_bytes: list[int] = []

        def join(tables: list[pa.Table]) -> pa.Table:
            """Join ``tables`` as the source does, recording the joined size."""
            result = joined(tables)
            joined_bytes.append(result.nbytes)
            return result

        monkeypatch.setattr(spiraldb_table_source, "_joined", join)

        # About the non-public batching: no public method shows the batch sizes.
        chunks = [s.as_table().num_rows for s in source._batch_streams()]  # pyright: ignore[reportPrivateUsage]

        assert chunks == [2, 3]
        assert joined_bytes and max(joined_bytes) <= bound

    def test_only_whole_scan_batches_are_joined(self, project, monkeypatch):
        """A batch that would take a chunk past ``batch_rows`` starts the next one.

        Scan batches of 3 and 2 rows, ``batch_rows=4``: the batches are handed on
        whole, never split to fill a chunk (ITL-1799).
        """
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 3)
        joined = spiraldb_table_source._joined  # pyright: ignore[reportPrivateUsage]
        joins: list[list[int]] = []

        def record(tables: list[pa.Table]) -> pa.Table:
            """Join ``tables`` as the source does, recording their row counts."""
            joins.append([t.num_rows for t in tables])
            return joined(tables)

        monkeypatch.setattr(spiraldb_table_source, "_joined", record)
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=4, tag_only_columns=True
        )

        # About the non-public batching: no public method shows the batch sizes.
        chunks = [s.as_table().num_rows for s in source._batch_streams()]  # pyright: ignore[reportPrivateUsage]

        assert chunks == [3, 2]
        assert joins == [[3], [2]]

    def test_a_byte_bound_hands_on_wide_rows_before_batch_rows(
        self, project, monkeypatch
    ):
        """Joining stops at the byte bound too, so wide rows are not held by thousands."""
        monkeypatch.setattr(spiraldb_table_source, "_CHUNK_BYTES", 1)
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        # About the non-public batching: no public method shows the batch sizes.
        sizes = [s.as_table().num_rows for s in source._batch_streams()]  # pyright: ignore[reportPrivateUsage]

        assert sizes == [2, 2, 1]

    def test_a_read_that_matches_nothing_has_the_schema_of_one_that_does(self, project):
        """A read matching no row yields nothing, with the schema of a full read."""
        nothing = SpiralDBTableSource(
            _PROJECT, "event", where={"subject_id": "nobody"}, tag_only_columns=True
        )
        rows = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        assert list(nothing.iter_data()) == []
        empty = nothing.as_table(all_info=True)
        assert empty.num_rows == 0
        assert empty.schema == rows.as_table(all_info=True).schema

    def test_a_metadata_change_after_construction_is_refused(self, project):
        """Field metadata changed after construction fails the check, and every read
        after it (ITL-1774: a read reuses the schema the build read): rebuild needed."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        marked = _rows([1]).cast(
            pa.schema(
                [
                    pa.field("subject_id", pa.string()),
                    pa.field("timestamp", pa.uint64()),
                    pa.field("amplitude", pa.float32(), metadata={"unit": "uV"}),
                ]
            )
        )
        project.table("default.event").record(marked.schema)

        for read in (source.check_for_new_data, source.as_table):
            with pytest.raises(
                ValueError, match="(?i)column 'amplitude'.*build the source again"
            ):
                read()

    def test_a_table_with_key_columns_only_is_refused(self, project):
        """A table never written, holding key columns only, is refused."""
        project.create_table("default.never_written", key_schema=_KEYS)

        with pytest.raises(ValueError, match="never_written.*data column"):
            SpiralDBTableSource(_PROJECT, "never_written", tag_only_columns=True)

    def test_schema_is_the_tables(self, project):
        """Keys are the tags and other columns data, all optional, in table order."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        assert source.keys() == (("subject_id", "timestamp"), ("amplitude",))
        tag_schema, data_schema = source.output_schema()
        assert dict(tag_schema) == {"subject_id": str | None, "timestamp": int | None}
        assert dict(data_schema) == {"amplitude": float | None}
        assert source.as_table().schema.names == [
            "subject_id",
            "timestamp",
            "amplitude",
        ]


class TestRows:
    """Every way of reading a source yields the same rows."""

    def test_streamed_rows_equal_as_table_rows(self, project):
        """``iter_data`` rows equal ``as_table`` rows, system columns included."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        streamed = [
            {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
            for tag, data in source.iter_data()
        ]
        table_rows = source.as_table(all_info=True).to_pylist()

        assert len(streamed) == _ROWS
        assert len(table_rows) == _ROWS
        for streamed_row, table_row in zip(streamed, table_rows, strict=True):
            shared = streamed_row.keys() & table_row.keys()
            assert {"subject_id", "timestamp", "amplitude"} <= shared
            assert any(name.startswith("_tag_record_id::") for name in shared)
            assert any(name.startswith("_source_") for name in shared)
            assert {k: streamed_row[k] for k in shared} == {
                k: table_row[k] for k in shared
            }

    def test_sorting_by_tags_sorts_across_batches(self, project):
        """``sort_by_tags`` orders the whole table by tag, not each batch alone."""
        keys = pa.schema([pa.field("k", pa.int64())])
        project.create_table("default.groups", key_schema=keys).write(
            pa.table({"k": [1, 2, 3, 4, 5], "g": [5, 4, 3, 2, 1], "v": [0.0] * 5})
        )
        source = SpiralDBTableSource(
            _PROJECT, "groups", tag_columns="g", tag_only_columns=True
        )

        table = source.as_table(columns={"sort_by_tags": True})

        assert table.column("g").to_pylist() == [1, 2, 3, 4, 5]
        assert table.column("k").to_pylist() == [5, 4, 3, 2, 1]

    def test_async_iteration_yields_the_same_rows(self, project):
        """``async_iter_data`` yields exactly the rows ``iter_data`` yields."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        async def collect() -> list[dict[str, object]]:
            """Return every row ``async_iter_data`` yields, tags and data merged."""
            return [
                {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
                async for tag, data in source.async_iter_data()
            ]

        expected = [
            {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
            for tag, data in source.iter_data()
        ]
        assert asyncio.run(collect()) == expected

    def test_dataframe_methods_return_the_rows(self, project):
        """``as_df``, ``as_lazy_frame`` and ``as_pandas_df`` return the rows read."""
        source = SpiralDBTableSource(_PROJECT, "event", limit=2, tag_only_columns=True)

        assert source.as_df().get_column("timestamp").to_list() == [1, 2]
        assert source.as_lazy_frame().collect().height == 2
        assert list(source.as_pandas_df()["timestamp"]) == [1, 2]


class TestRestrictions:
    """``where``, ``limit``, ``asof`` and the size arguments shape the read."""

    def test_limit_reads_the_first_rows_in_key_order(self, project):
        """``limit`` reads the first rows in key order and is passed to the scan."""
        source = SpiralDBTableSource(_PROJECT, "event", limit=2, tag_only_columns=True)

        assert _timestamps(source) == [1, 2]
        assert fake_spiral_sdk.scan_log[-1].kwargs["limit"] == 2

    def test_where_reads_only_matching_rows(self, project):
        """``where`` reads only the rows whose columns equal the given values."""
        project.table("default.event").write(_rows([7, 8], subject="m2"))
        source = SpiralDBTableSource(
            _PROJECT, "event", where={"subject_id": "m2"}, tag_only_columns=True
        )

        assert _timestamps(source) == [7, 8]

    def test_where_and_limit_together(self, project):
        """``where`` with ``limit`` reads the first matching rows."""
        project.table("default.event").write(_rows([7, 8], subject="m2"))
        source = SpiralDBTableSource(
            _PROJECT,
            "event",
            where={"subject_id": "m2"},
            limit=1,
            tag_only_columns=True,
        )

        assert _timestamps(source) == [7]

    def test_where_on_an_unknown_column_is_refused(self, project):
        """A ``where`` on a column the table lacks is refused at construction."""
        with pytest.raises(ValueError, match="nope"):
            SpiralDBTableSource(
                _PROJECT, "event", where={"nope": 1}, tag_only_columns=True
            )

    def test_sizes_must_be_positive(self, project):
        """A zero ``limit``, ``max_rows`` or ``batch_rows`` is refused."""
        with pytest.raises(ValueError, match="limit"):
            SpiralDBTableSource(_PROJECT, "event", limit=0, tag_only_columns=True)
        with pytest.raises(ValueError, match="max_rows"):
            SpiralDBTableSource(_PROJECT, "event", max_rows=0, tag_only_columns=True)
        with pytest.raises(ValueError, match="batch_rows"):
            SpiralDBTableSource(_PROJECT, "event", batch_rows=0, tag_only_columns=True)

    @pytest.mark.parametrize("name", ["limit", "max_rows", "batch_rows"])
    def test_a_bool_is_not_a_size(self, project, name):
        """``True`` is refused as ``limit``, ``max_rows`` or ``batch_rows``."""
        with pytest.raises(ValueError, match=name):
            # A bool where an int is declared: the call a type checker would refuse.
            sizes: dict[str, Any] = {name: True}
            SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True, **sizes)

    def test_every_read_of_one_source_uses_the_version_it_was_built_at(self, project):
        """Every read scans the version current at construction, not a later write."""
        table = project.table("default.event")
        version = table.last_modified_at()
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        table.write(_rows([9]))

        source.as_table()
        list(source.iter_data())

        assert [scan.kwargs["asof"] for scan in fake_spiral_sdk.scan_log] == [
            version
        ] * 2

    def test_a_given_version_is_used(self, project):
        """A given ``asof`` is passed to the scan and kept in the config."""
        source = SpiralDBTableSource(_PROJECT, "event", asof=1, tag_only_columns=True)

        source.as_table()

        assert fake_spiral_sdk.scan_log[-1].kwargs["asof"] == 1
        assert source.to_config()["asof"] == 1

    def test_a_given_version_zero_is_used(self, project):
        """An ``asof`` of ``0`` is used, not taken as unset.

        The source is built from the version it reads (CodeRabbit on #675), and
        version 0 is the table before its first write: key columns only, so the
        source is refused for having no data column. Taken as unset, it would
        read the latest version and be built.
        """
        with pytest.raises(ValueError, match="No data columns"):
            SpiralDBTableSource(_PROJECT, "event", asof=0, tag_only_columns=True)


class TestRowCap:
    """``max_rows`` refuses a read that could exceed it."""

    def test_a_read_over_the_cap_is_refused_before_scanning(self, project):
        """A read that hands rows on over ``max_rows`` fails before any scan, saying
        how to narrow it."""
        source = SpiralDBTableSource(
            _PROJECT, "event", max_rows=3, tag_only_columns=True
        )

        with pytest.raises(SourceTooLargeError) as raised:
            next(source.iter_data())

        assert fake_spiral_sdk.scan_log == []
        message = str(raised.value)
        assert "more than 3 rows" in message and "max_rows=3" in message
        # Counting stopped one past the cap.
        assert [c.limit for c in fake_spiral_sdk.count_log] == [4]
        assert "limit=" in message and "where=" in message

    def test_a_whole_table_over_the_cap_is_refused_without_a_count(self, project):
        """``as_table`` hands no row on before it ends: it reads one row past the cap
        and refuses with the error a counted read gives, with no separate count
        (ITL-1457)."""
        source = SpiralDBTableSource(
            _PROJECT, "event", max_rows=3, tag_only_columns=True
        )

        with pytest.raises(SourceTooLargeError) as raised:
            source.as_table()

        assert fake_spiral_sdk.count_log == []
        assert [s.limit for s in fake_spiral_sdk.scan_log] == [4]
        with pytest.raises(SourceTooLargeError) as counted:
            next(source.iter_data())
        assert [c.limit for c in fake_spiral_sdk.count_log] == [4]
        assert str(raised.value) == str(counted.value)

    def test_a_limit_within_the_cap_is_read(self, project):
        """A ``limit`` within ``max_rows`` lets a larger table be read."""
        source = SpiralDBTableSource(
            _PROJECT, "event", max_rows=3, limit=3, tag_only_columns=True
        )

        assert _timestamps(source) == [1, 2, 3]

    def test_a_limit_over_the_cap_is_refused(self, project):
        """A ``limit`` above ``max_rows`` is refused, naming the limit."""
        source = SpiralDBTableSource(
            _PROJECT, "event", max_rows=3, limit=4, tag_only_columns=True
        )

        with pytest.raises(SourceTooLargeError, match="limit=4"):
            source.as_table()

    def test_a_filtered_read_over_the_cap_stops_while_reading(self, project):
        """A ``where`` read that turns out over ``max_rows`` fails while reading."""
        source = SpiralDBTableSource(
            _PROJECT,
            "event",
            max_rows=3,
            where={"subject_id": "m1"},
            tag_only_columns=True,
        )

        with pytest.raises(SourceTooLargeError, match="max_rows=3"):
            list(source.iter_data())

    @pytest.mark.parametrize("route", ["as_table", "iter_data"])
    def test_a_filtered_read_over_the_cap_takes_no_further_scan_batch(
        self, project, route
    ):
        """The cap is checked on each scan batch as it is taken (ITL-1799).

        ``max_rows=1`` and 2-row scan batches: the first batch is over the cap, so no
        second batch is taken, however many rows a chunk could still join.
        """
        source = SpiralDBTableSource(
            _PROJECT,
            "event",
            max_rows=1,
            where={"subject_id": "m1"},
            tag_only_columns=True,
        )

        with pytest.raises(SourceTooLargeError, match="max_rows=1"):
            if route == "as_table":
                source.as_table()
            else:
                list(source.iter_data())
        assert [scan.batches_read for scan in fake_spiral_sdk.scan_log] == [1]

    def test_a_filtered_read_within_the_cap_is_read(self, project):
        """A ``where`` read matching no more than ``max_rows`` rows is read."""
        project.table("default.event").write(_rows([7, 8], subject="m2"))
        source = SpiralDBTableSource(
            _PROJECT,
            "event",
            max_rows=3,
            where={"subject_id": "m2"},
            tag_only_columns=True,
        )

        assert _timestamps(source) == [7, 8]

    def test_no_cap(self, project):
        """``max_rows=None`` reads the whole table."""
        source = SpiralDBTableSource(
            _PROJECT, "event", max_rows=None, tag_only_columns=True
        )

        assert len(_timestamps(source)) == _ROWS


class TestIdentity:
    """A source's identity names its table, not the restrictions on the read."""

    def test_default_source_id_names_the_table_and_carries_its_spiral_id(self, project):
        """The default source id is ``<project>/<dataset>.<table>@<table id>``."""
        source = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        table_id = project.table("default.event").table_id

        assert source.table_id == table_id
        assert source.source_id == (
            f"spiraldb_table_v1:{_PROJECT}.default.event@{table_id}"
        )

    def test_a_given_source_id_is_used_as_it_is(self, project):
        """A ``source_id`` given by the user is used unchanged."""
        assert SpiralDBTableSource(
            _PROJECT, "event", source_id="mine", tag_only_columns=True
        ).source_id == ("spiraldb_table_v1:mine")

    def test_a_recreated_table_is_a_different_source(self, project):
        """A recreated table is a new source; only its pipeline hash is unchanged."""
        before = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        before_ids = _record_ids(before)
        project.drop_table("default.event")
        project.create_table("default.event", key_schema=_KEYS).write(
            _rows([1, 2, 3, 4, 5])
        )
        after = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)

        assert after.source_id != before.source_id
        assert after.content_hash() != before.content_hash()
        assert after.pipeline_hash() == before.pipeline_hash()
        # The record id is the row's key, not the source: the same key, the same id
        # (ITL-1154); the source-id system tag tells the two tables' rows apart.
        assert _record_ids(after)[1] == before_ids[1]
        # The check (which every run makes first) refuses the old source, and so does
        # every read after it (ITL-1774).
        for read in (before.check_for_new_data, before.as_table):
            with pytest.raises(ValueError, match="dropped and created again"):
                read()

    def test_restrictions_do_not_change_identity(self, project):
        """Restrictions on the read leave the source id and both hashes unchanged."""
        whole = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        part = SpiralDBTableSource(
            _PROJECT,
            "event",
            where={"subject_id": "m1"},
            limit=2,
            asof=1,
            max_rows=9,
            tag_only_columns=True,
        )

        assert part.source_id == whole.source_id
        assert part.content_hash() == whole.content_hash()
        assert part.pipeline_hash() == whole.pipeline_hash()


class TestRecordIdentity:
    """A row's record identity comes from its primary key."""

    def test_the_row_token_is_the_json_of_the_primary_key(self, project):
        """The record id is the canonical JSON of the primary key (ITL-1154)."""
        source = SpiralDBTableSource(_PROJECT, "event", limit=1, tag_only_columns=True)
        token = '{"subject_id":"m1","timestamp":1}'

        (info,) = source.as_table(columns={"source": True}).column("_source_amplitude")

        assert info.as_py() == f"{source.source_id}::{token}::amplitude"

    def test_a_row_has_the_same_record_id_in_every_read(self, project):
        """A row has the same record id in a whole, a limited and a filtered read."""
        whole = _record_ids(
            SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        )
        limited = _record_ids(
            SpiralDBTableSource(_PROJECT, "event", limit=2, tag_only_columns=True)
        )
        filtered = _record_ids(
            SpiralDBTableSource(
                _PROJECT, "event", where={"timestamp": 4}, tag_only_columns=True
            )
        )

        assert len(set(whole.values())) == _ROWS
        assert limited == {t: whole[t] for t in (1, 2)}
        assert filtered == {4: whole[4]}

    def test_a_row_keeps_its_record_id_when_an_earlier_key_is_added(self, project):
        """Adding a row with an earlier key leaves the other record ids unchanged."""
        before = _record_ids(
            SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        )
        project.table("default.event").write(_rows([0]))

        after = _record_ids(
            SpiralDBTableSource(_PROJECT, "event", max_rows=None, tag_only_columns=True)
        )

        assert list(after) == [0, 1, 2, 3, 4, 5]
        assert {t: after[t] for t in before} == before

    def test_record_ids_do_not_depend_on_tag_columns(self, project):
        """Choosing other tag columns leaves the record ids unchanged."""
        by_key = _record_ids(
            SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True)
        )
        by_subject = _record_ids(
            SpiralDBTableSource(
                _PROJECT, "event", tag_columns="subject_id", tag_only_columns=True
            )
        )

        assert by_subject == by_key


class TestSaveAndLoad:
    """A source saved to its config loads as the same source."""

    def test_config_round_trip_reads_no_rows(self, project):
        """A config round trip keeps the arguments and hash and scans nothing."""
        source = SpiralDBTableSource(
            _PROJECT,
            "event",
            where={"subject_id": "m1", "timestamp": 2},
            limit=3,
            max_rows=50,
            batch_rows=7,
            tag_only_columns=True,
        )
        config = source.to_config()

        loaded = resolve_source_from_config(config)

        assert fake_spiral_sdk.scan_log == []
        assert isinstance(loaded, SpiralDBTableSource)
        assert loaded.to_config() == config
        assert loaded.content_hash() == source.content_hash()
        assert config["table_id"] == source.table_id
        assert _timestamps(loaded) == [2]

    def test_a_date_and_time_in_where_survive_the_round_trip(self, project):
        """A datetime value in ``where`` survives the config round trip."""
        keys = pa.schema([pa.field("start", pa.timestamp("us"))])
        start = dt.datetime(2026, 3, 24, 17, 54, 17)
        project.create_table("default.session", key_schema=keys).write(
            pa.table({"start": pa.array([start], pa.timestamp("us")), "n": [1]})
        )
        source = SpiralDBTableSource(
            _PROJECT, "session", where={"start": start}, tag_only_columns=True
        )

        loaded = SpiralDBTableSource.from_config(source.to_config())

        assert loaded.as_table().num_rows == 1

    def test_bytes_in_where_survive_a_json_round_trip(self, project):
        """A bytes value in ``where`` survives saving the config as JSON."""
        keys = pa.schema([pa.field("blob", pa.binary())])
        project.create_table("default.blobs", key_schema=keys).write(
            pa.table({"blob": pa.array([b"\x00\xff", b"\x01"]), "n": [1, 2]})
        )
        # A bytes key cannot identify a row (ITL-1154): the int column ``n`` does.
        source = SpiralDBTableSource(
            _PROJECT,
            "blobs",
            where={"blob": b"\x00\xff"},
            record_id_columns="n",
            tag_only_columns=True,
        )

        saved = json.loads(json.dumps(source.to_config()))
        loaded = SpiralDBTableSource.from_config(saved)

        assert loaded.to_config() == saved
        assert loaded.as_table().column("n").to_pylist() == [1]

    def test_loading_refuses_a_name_that_now_leads_to_another_table(self, project):
        """Loading refuses a name that now opens a recreated table, naming both ids."""
        config = SpiralDBTableSource(
            _PROJECT, "event", tag_only_columns=True
        ).to_config()
        project.drop_table("default.event")
        project.create_table("default.event", key_schema=_KEYS).write(_rows([1]))
        new_id = project.table("default.event").table_id

        with pytest.raises(ValueError) as raised:
            SpiralDBTableSource.from_config(config)

        assert config["table_id"] in str(raised.value)
        assert new_id in str(raised.value)


class TestInAJob:
    """A source in a ``PipelineJob`` has each row computed once."""

    def _job(
        self, store: Path, calls: list[float | None], max_rows: int | None = 100_000
    ) -> PipelineJob:
        """Build a job that doubles ``amplitude`` over the ``event`` table.

        Args:
            store: The Delta store directory.
            calls: Receives each amplitude the pod is called with.
            max_rows: The source's row cap.
        """

        @function_pod(output_keys="doubled")
        def double(amplitude: float | None) -> float | None:
            """Return twice ``amplitude``, recording the call."""
            calls.append(amplitude)
            return None if amplitude is None else 2 * amplitude

        job = PipelineJob(name="events", database=DeltaTableDatabase(store))
        with job:
            double.pod(
                SpiralDBTableSource(
                    _PROJECT, "event", max_rows=max_rows, tag_only_columns=True
                ),
                label="double",
            )
        return job

    @pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator])
    def test_run_rerun_and_an_appended_row(self, project, tmp_path, orchestrator):
        """A rerun computes nothing; then an appended row is the only one computed."""

        def run(calls: list[float | None]) -> PipelineJob:
            """Build and run the job, recording the pod's calls in ``calls``."""
            job = self._job(tmp_path / "store", calls)
            job.run(orchestrator=orchestrator() if orchestrator else None)
            return job

        calls: list[float | None] = []
        first = run(calls)
        assert set(calls) == {1.5, 2.5, 3.5, 4.5, 5.5} and len(calls) == _ROWS
        assert first.nodes["double"].as_table().num_rows == _ROWS

        calls.clear()
        run(calls)
        assert calls == []

        # A new row, with a key before every other, is the only one computed.
        project.table("default.event").write(_rows([0]))
        third = run(calls)
        assert calls == [0.5]
        assert third.nodes["double"].get_all_records().num_rows == _ROWS + 1

    def test_a_job_over_the_cap_fails_before_computing(self, project, tmp_path):
        """A job whose source is over its cap fails before the pod is called."""
        calls: list[float | None] = []
        job = self._job(tmp_path / "store", calls, max_rows=3)

        with pytest.raises(SourceTooLargeError):
            job.run()

        assert calls == []


class TestNotebookPreview:
    """A source shown at the end of a notebook cell reads a head of at most 10 rows."""

    @pytest.fixture()
    def big(self, project):
        """Add a 25-row ``big`` table and clear the scan log."""
        project.create_table("default.big", key_schema=_KEYS).write(
            _rows(list(range(1, 26)))
        )
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        return project

    @staticmethod
    def _scan_limits() -> list[object]:
        """Return the ``limit`` of every scan opened, oldest first."""
        return [scan.kwargs.get("limit") for scan in fake_spiral_sdk.scan_log]

    def test_display_reads_one_head_of_ten_rows(self, big):
        """The notebook display is ``head()``: one 10-row scan, headed with the size."""
        source = SpiralDBTableSource(
            _PROJECT, "big", label="big", tag_only_columns=True
        )

        html = source._repr_html_()

        assert self._scan_limits() == [10]
        assert (
            "SpiralDBTableSource[big] — 10 rows read, sorted by tags, of about 25"
            in html
        )
        assert "shape: (10, 3)" in html
        # The two tag columns are marked in the display (ITL-1081).
        assert "bold = tag" in html
        assert html.count("font-weight:bold") == 2

    def test_head_reads_one_bounded_scan(self, big):
        """``head()`` reads one scan of at most 10 rows and says the table's size."""
        source = SpiralDBTableSource(
            _PROJECT, "big", label="big", tag_only_columns=True
        )

        head = source.head()

        assert self._scan_limits() == [10]
        assert head.header() == "SpiralDBTableSource[big] — first 10 rows of about 25"
        assert (head.total_rows, head.total_is_estimate) == (25, True)
        assert len(head) == 10

    def test_a_sorted_head_sorts_only_the_rows_it_read(self, project):
        """``sort_by_tags`` reorders the one bounded read and reads no more (ITL-1053).

        The table is read in key order (subject, then timestamp) but tagged by
        ``timestamp``, so the first ten rows read are not in tag order.
        """
        table = project.create_table("default.mixed", key_schema=_KEYS)
        table.write(_rows([10, 20, 30, 40, 50], subject="m1"))
        table.write(_rows([1, 2, 3, 4, 5, 6], subject="m2"))
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        source = SpiralDBTableSource(
            _PROJECT,
            "mixed",
            tag_columns=["timestamp"],
            label="mixed",
            tag_only_columns=True,
        )

        unsorted_head = source.head()
        sorted_head = source.head(columns={"sort_by_tags": True})

        assert self._scan_limits() == [10, 10]
        read = cast(list[int], unsorted_head.table.column("timestamp").to_pylist())
        assert read == [10, 20, 30, 40, 50, 1, 2, 3, 4, 5]
        assert sorted_head.table.column("timestamp").to_pylist() == sorted(read)
        assert "10 rows read, sorted by tags" in sorted_head.header()

    def test_an_unlabelled_source_is_shown_by_its_table_name(self, big):
        """With no label, the header names the table; the label itself is unchanged."""
        source = SpiralDBTableSource(_PROJECT, "big", tag_only_columns=True)

        assert source.head().header().startswith("SpiralDBTableSource[big] — ")
        assert source.label == "SpiralDBTableSource"

    def test_a_table_above_the_cap_previews_without_raising(self, big):
        """A source refused by its cap still previews a 10-row head."""
        source = SpiralDBTableSource(
            _PROJECT, "big", max_rows=20, tag_only_columns=True
        )
        with pytest.raises(SourceTooLargeError):
            source.as_table()
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()

        html = source._repr_html_()

        assert self._scan_limits() == [10]
        assert "10 rows read, sorted by tags, of more than 20" in html

    def test_a_small_table_shows_all_its_rows(self, project):
        """A table of fewer than 10 rows is shown whole, saying so."""
        head = SpiralDBTableSource(_PROJECT, "event", tag_only_columns=True).head()

        assert self._scan_limits() == [10]
        assert head.header().endswith(" — all 5 rows")
        assert len(head) == 5

    def test_the_sources_own_limit_bounds_the_head(self, big):
        """A ``limit`` below 10 bounds the head, shown as all rows."""
        head = SpiralDBTableSource(
            _PROJECT, "big", limit=3, tag_only_columns=True
        ).head()

        assert self._scan_limits() == [3]
        assert head.header().endswith(" — all 3 rows")

    def test_a_limit_above_the_head_is_the_row_count_shown(self, big):
        """A ``limit`` above 10 reads 10 rows and is shown as the row count."""
        head = SpiralDBTableSource(
            _PROJECT, "big", limit=15, tag_only_columns=True
        ).head()

        assert self._scan_limits() == [10]
        assert head.header().endswith(" — first 10 rows of about 15")

    def test_where_is_applied_and_named(self, big):
        """A ``where`` restricts the head and is named in the header."""
        head = SpiralDBTableSource(
            _PROJECT, "big", where={"subject_id": "m1"}, tag_only_columns=True
        ).head()

        assert self._scan_limits() == [10]
        assert head.header().endswith(
            " — first 10 matching rows (where subject_id='m1'); "
            "the table has about 25 rows"
        )

    def test_the_header_is_escaped_in_the_display(self, project):
        """A ``where`` value with markup characters is shown as text, not markup."""
        project.create_table("default.marked", key_schema=_KEYS).write(
            _rows(list(range(1, 26)), subject="<b>")
        )
        source = SpiralDBTableSource(
            _PROJECT, "marked", where={"subject_id": "<b>"}, tag_only_columns=True
        )

        html = source._repr_html_()

        assert (
            "10 matching rows read, sorted by tags (where subject_id='&lt;b&gt;'); "
            "the table has about 25 rows"
        ) in html
        assert "<b>'" not in html

    def test_head_with_all_info_shows_system_columns(self, big):
        """``head(all_info=True)`` shows the system tag columns, from the same scan."""
        head = SpiralDBTableSource(_PROJECT, "big", tag_only_columns=True).head(
            all_info=True
        )

        assert self._scan_limits() == [10]
        assert any(c.startswith("_tag_record_id::") for c in head.table.column_names)

    def test_repr_reads_nothing(self, big):
        """``repr`` is the class name and scans nothing."""
        source = SpiralDBTableSource(_PROJECT, "big", tag_only_columns=True)

        assert repr(source) == "SpiralDBTableSource"
        assert fake_spiral_sdk.scan_log == []

    def test_switched_off_preview_shows_the_schema_without_a_scan(
        self, big, monkeypatch
    ):
        # About the non-public switch: the fallback kept for the ITL-991 ruling.
        """With the preview off, ``head()`` shows the empty schema, unscanned."""
        monkeypatch.setattr(SpiralDBTableSource, "_preview_reads_rows", False)
        source = SpiralDBTableSource(
            _PROJECT, "big", label="big", tag_only_columns=True
        )

        head = source.head()
        html = source._repr_html_()

        assert fake_spiral_sdk.scan_log == []
        assert head.header() == (
            "SpiralDBTableSource[big] — rows not read; the table has about 25 rows"
        )
        assert head.table.num_rows == 0
        assert head.table.num_columns == 3
        # The two tag columns are marked in the display (ITL-1081).
        assert "bold = tag" in html
        assert html.count("font-weight:bold") == 2


class TestNamedKeyColumns:
    """``record_id_columns`` on a SpiralDB table (ITL-1154)."""

    def test_a_key_repeated_in_another_slice_is_refused(self, project):
        """Keys must be unique across the whole read, not only within one slice."""
        source = SpiralDBTableSource(
            _PROJECT, "event", batch_rows=1, record_id_columns="subject_id"
        )
        with pytest.raises(RowIdentifierError, match="appears in two rows"):
            list(source.iter_data())

    def test_a_key_repeated_in_another_scan_batch_of_one_chunk_is_refused(
        self, project
    ):
        """Scan batches joined into one chunk still refuse a repeated key (ITL-1799)."""
        source = SpiralDBTableSource(_PROJECT, "event", record_id_columns="subject_id")
        with pytest.raises(RowIdentifierError, match="SpiralDB table .* appears in"):
            list(source.iter_data())

    def test_named_keys_leave_the_primary_key_as_the_tags(self, project):
        """The default tags are the primary key, whatever identifies the rows."""
        source = SpiralDBTableSource(_PROJECT, "event", record_id_columns="timestamp")
        assert tuple(source.keys()[0]) == ("subject_id", "timestamp")

    def test_position_is_not_offered(self, project):
        """A SpiralDB scan order does not identify a row: ``()`` is refused."""
        with pytest.raises(ValueError, match="record_id_columns=\\(\\)"):
            SpiralDBTableSource(_PROJECT, "event", record_id_columns=())
