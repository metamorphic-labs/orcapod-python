"""Tests for ``DerivedSource(origin, tags_as_data=...)`` (ITL-939).

A derived source built with ``tags_as_data`` is a new root source over another source or a
job node. Its tags are the origin's tags; its data columns are the origin's data columns plus
a copy of each mapped tag column under the given name. It has source provenance of its own.

The synthetic tables share a time key that a pod also needs for time arithmetic.
"""

from __future__ import annotations

import datetime as dt
import itertools
import sqlite3
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.sources import CachedSource, DerivedSource, RootSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.utils.schema_utils import arrow_schema_identity
from orcapod.errors import (
    InputValidationError,
    RowIdentifierError,
    SourceSlotNameCollisionError,
)
from orcapod.operators import Join, SelectDataColumns
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.types import ColumnConfig
from orcapod.sources import ArrowTableSource, DictSource, SQLiteTableSource

from ..operators.several_items import MAIN, TAGS_FIRST, Arrangement, make_source

pytestmark = pytest.mark.filterwarnings(
    "ignore:tags_as_data is provisional:orcapod.errors.ProvisionalHashWarning"
)

UTC = dt.timezone.utc
TS = pa.timestamp("us", tz="UTC")
S1 = dt.datetime(2026, 1, 5, 9, 0, tzinfo=UTC)
S2 = dt.datetime(2026, 1, 6, 9, 30, tzinfo=UTC)
S3 = dt.datetime(2026, 1, 5, 14, 0, tzinfo=UTC)
STARTS = [S1, S1, S2, S2, S3]
ONSETS_S = [60.0, 900.0, 120.0, 1500.0, 30.0]
EXPERIMENT_KEYS = ["subject_id", "session_start_datetime", "experiment_index"]
SESSION_KEYS = ["subject_id", "session_start_datetime"]
COPY = {"session_start_datetime": "session_start"}


def _micros(t: dt.datetime) -> int:
    """Return ``t`` as microseconds since the epoch."""
    return int(t.timestamp() * 1_000_000)


def _experiment_table(*, nullable_keys: bool = False) -> pa.Table:
    """Return the fixture with two rows for each start time."""
    schema = pa.schema(
        [
            pa.field("subject_id", pa.large_string(), nullable=nullable_keys),
            pa.field("session_start_datetime", TS, nullable=nullable_keys),
            pa.field("experiment_index", pa.uint32(), nullable=nullable_keys),
            pa.field("experiment_start_timestamp", pa.uint64(), nullable=False),
            pa.field("task_id", pa.large_string(), nullable=False),
        ]
    )
    return pa.table(
        {
            "subject_id": ["m1", "m1", "m1", "m1", "m2"],
            "session_start_datetime": STARTS,
            "experiment_index": [0, 1, 0, 1, 0],
            "experiment_start_timestamp": [
                _micros(s) + int(o * 1_000_000) for s, o in zip(STARTS, ONSETS_S)
            ],
            "task_id": ["fv", "fv", "fv", "gz", "fv"],
        },
        schema=schema,
    )


def _session_table() -> pa.Table:
    """Return the fixture with distinct start times for the same entity."""
    schema = pa.schema(
        [
            pa.field("subject_id", pa.large_string(), nullable=False),
            pa.field("session_start_datetime", TS, nullable=False),
            pa.field("booth", pa.large_string(), nullable=False),
        ]
    )
    return pa.table(
        {
            "subject_id": ["m1", "m1", "m2"],
            "session_start_datetime": [S1, S2, S3],
            "booth": ["A", "B", "A"],
        },
        schema=schema,
    )


def _experiment(source_id: str = "experiment", **kwargs) -> ArrowTableSource:
    """Return the ``experiment`` table as a source with its keys as tags."""
    return ArrowTableSource(
        _experiment_table(**kwargs),
        tag_columns=EXPERIMENT_KEYS,
        tag_only_columns=True,
        source_id=source_id,
    )


def _session() -> ArrowTableSource:
    """Return the ``session`` table as a source with its keys as tags."""
    return ArrowTableSource(
        _session_table(),
        tag_columns=SESSION_KEYS,
        tag_only_columns=True,
        source_id="session",
    )


def _prefixed(table: pa.Table, prefix: str) -> list[str]:
    """Return the names of the table's columns that start with ``prefix``."""
    return [c for c in table.column_names if c.startswith(prefix)]


@function_pod(output_keys="onset_s")
def onset_s(session_start: dt.datetime, experiment_start_timestamp: int) -> float:
    """Return seconds from the session start to the experiment start."""
    return experiment_start_timestamp / 1e6 - session_start.timestamp()


@function_pod(output_keys="n")
def name_length(name_copy: str) -> int:
    """Return the length of the copied key."""
    return len(name_copy)


# ---------------------------------------------------------------------------
# Columns, types and values
# ---------------------------------------------------------------------------


class TestColumns:
    def test_is_a_root_source_with_no_upstreams(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        assert isinstance(derived, RootSource)
        assert derived.upstreams == ()
        assert derived.producer is None

    def test_tags_are_the_origins_and_copy_is_appended_to_data(self):
        origin = _experiment()
        derived = DerivedSource(
            origin, tags_as_data=COPY, source_id="with_tags_as_data"
        )
        assert derived.keys() == (
            tuple(EXPERIMENT_KEYS),
            ("experiment_start_timestamp", "task_id", "session_start"),
        )
        tag_schema, data_schema = derived.output_schema()
        assert dict(tag_schema) == dict(origin.output_schema()[0])
        assert dict(data_schema) == {
            **dict(origin.output_schema()[1]),
            "session_start": dt.datetime,
        }

    def test_copy_values_equal_the_tag_values(self):
        table = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        ).as_table()
        assert table["session_start"].equals(table["session_start_datetime"])
        assert table.num_rows == 5

    def test_iter_data_carries_the_value_in_tag_and_data(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        pairs = list(derived.iter_data())
        assert len(pairs) == 5
        for tag, data in pairs:
            assert data["session_start"] == tag["session_start_datetime"]

    def test_several_copies_follow_map_order(self):
        derived = DerivedSource(
            _experiment(),
            tags_as_data={"experiment_index": "idx", "subject_id": "subject"},
            source_id="with_tags_as_data",
        )
        assert derived.keys()[1] == (
            "experiment_start_timestamp",
            "task_id",
            "idx",
            "subject",
        )
        table = derived.as_table()
        assert table.schema.field("idx").type == pa.uint32()
        assert table["subject"].to_pylist() == ["m1", "m1", "m1", "m1", "m2"]

    def test_origin_is_not_changed(self):
        origin = _experiment()
        before = (
            origin.content_hash(),
            origin.pipeline_hash(),
            origin.keys(),
            origin.as_table(all_info=True),
        )
        DerivedSource(
            origin, tags_as_data=COPY, source_id="with_tags_as_data"
        ).as_table()
        assert origin.content_hash() == before[0]
        assert origin.pipeline_hash() == before[1]
        assert origin.keys() == before[2]
        assert origin.as_table(all_info=True).equals(before[3])


class TestArrowTypesPreserved:
    def test_not_null_tag_gives_not_null_copy_of_same_type(self):
        origin = _experiment()
        table = DerivedSource(
            origin, tags_as_data=COPY, source_id="with_tags_as_data"
        ).as_table()
        tag_field = origin.as_table().schema.field("session_start_datetime")
        copy_field = table.schema.field("session_start")
        assert copy_field.type == tag_field.type == TS
        assert copy_field.nullable is False

    def test_nullable_tag_gives_nullable_copy(self):
        derived = DerivedSource(
            _experiment(nullable_keys=True),
            tags_as_data=COPY,
            source_id="with_tags_as_data",
        )
        assert derived.as_table().schema.field("session_start").nullable is True
        assert derived.output_schema()[1]["session_start"] == dt.datetime | None

    def test_narrow_integer_width_is_kept(self):
        derived = DerivedSource(
            _experiment(),
            tags_as_data={"experiment_index": "idx"},
            source_id="with_tags_as_data",
        )
        assert derived.as_table().schema.field("idx").type == pa.uint32()

    def test_logical_type_is_kept(self):
        origin = DictSource(
            data=[
                {"file": Path("/data/a.bin"), "size": 1},
                {"file": Path("/data/b.bin"), "size": 2},
            ],
            tag_columns=["file"],
            tag_only_columns=True,
            source_id="files",
        )
        derived = DerivedSource(
            origin, tags_as_data={"file": "file_path"}, source_id="with_tags_as_data"
        )
        table = derived.as_table()
        assert (
            table.schema.field("file_path").type
            == origin.as_table().schema.field("file").type
        )
        assert derived.output_schema()[1]["file_path"] is Path
        assert [d["file_path"] for _, d in derived.iter_data()] == [
            Path("/data/a.bin"),
            Path("/data/b.bin"),
        ]

    def test_field_metadata_is_kept(self):
        schema = pa.schema(
            [
                pa.field("k", pa.int8(), nullable=False, metadata={b"unit": b"s"}),
                pa.field("x", pa.int64(), nullable=False),
            ]
        )
        origin = ArrowTableSource(
            pa.table({"k": [1, 2], "x": [10, 20]}, schema=schema),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="meta",
        )
        table = DerivedSource(
            origin, tags_as_data={"k": "k_copy"}, source_id="with_tags_as_data"
        ).as_table()
        copy_field = table.schema.field("k_copy")
        assert copy_field.type == pa.int8()
        assert copy_field.metadata == origin.as_table().schema.field("k").metadata


# ---------------------------------------------------------------------------
# Provenance and identity
# ---------------------------------------------------------------------------


class TestProvenance:
    def test_no_default_source_id(self):
        """``tags_as_data`` needs a ``source_id`` (developer, November 21, 2026, ITL-1313)."""
        with pytest.raises(ValueError, match="needs a source_id"):
            DerivedSource(_experiment(), tags_as_data=COPY)

    def test_no_default_source_id_refused_before_the_origin_is_read(self):
        class Untouchable:
            """An origin that fails whenever it is used."""

            def __getattr__(self, name):
                raise AssertionError(f"the origin was read ({name})")

        with pytest.raises(ValueError, match="needs a source_id"):
            DerivedSource(Untouchable(), tags_as_data=COPY)  # pyright: ignore[reportArgumentType]

    def test_config_key_names_the_class(self):
        derived = DerivedSource(_experiment(), tags_as_data=COPY, source_id="exp")
        assert derived.to_config()["source_type"] == DerivedSource.SOURCE_KIND
        assert DerivedSource.SOURCE_KIND == "derived"

    @pytest.mark.parametrize("given", ["exp_t0", "experiment:with_start", "a.b"])
    def test_source_id_is_used_as_is_in_values_and_tokens(self, given):
        derived = DerivedSource(_experiment(), tags_as_data=COPY, source_id=given)
        full = f"derived_v1:{given}"
        assert derived.source_id == full
        table = derived.as_table(all_info=True)
        (sid_col,) = _prefixed(table, "_tag_source_id")
        (rid_col,) = _prefixed(table, "_tag_record_id")
        assert set(table[sid_col].to_pylist()) == {full}
        token = table["_source_session_start"][0].as_py()
        assert token.split("::") == [full, table[rid_col][0].as_py(), "session_start"]

    def test_several_source_ids_give_several_sources(self):
        sources = [
            DerivedSource(_experiment(), tags_as_data=COPY, source_id=name)
            for name in ("first", "second", "third")
        ]
        assert len({s.content_hash() for s in sources}) == 3
        assert len({s.pipeline_hash() for s in sources}) == 1

    def test_record_id_columns_change_the_identity_not_the_source_id(self):
        origin = _experiment()
        by_position = DerivedSource(origin, tags_as_data=COPY, source_id="exp")
        by_value = DerivedSource(
            origin,
            tags_as_data=COPY,
            record_id_columns="experiment_start_timestamp",
            source_id="exp",
        )
        assert by_value.source_id == by_position.source_id == "derived_v1:exp"
        assert by_value.content_hash() != by_position.content_hash()
        assert by_value.pipeline_hash() == by_position.pipeline_hash()

    def test_explicit_source_id_replaces_the_default(self):
        derived = DerivedSource(_experiment(), tags_as_data=COPY, source_id="exp_t0")
        assert derived.source_id == "derived_v1:exp_t0"
        table = derived.as_table(all_info=True)
        (sid_col,) = _prefixed(table, "_tag_source_id")
        assert set(table[sid_col].to_pylist()) == {"derived_v1:exp_t0"}
        assert (
            table["_source_session_start"][0].as_py().startswith("derived_v1:exp_t0::")
        )

    def test_system_tags_are_its_own(self):
        origin = _experiment()
        derived = DerivedSource(
            origin, tags_as_data=COPY, source_id="with_tags_as_data"
        )
        o_table = origin.as_table(all_info=True)
        d_table = derived.as_table(all_info=True)
        o_cols = _prefixed(o_table, "_tag_")
        d_cols = _prefixed(d_table, "_tag_")
        assert len(d_cols) == 2
        assert set(d_cols).isdisjoint(o_cols)
        (sid_col,) = _prefixed(d_table, "_tag_source_id")
        assert set(d_table[sid_col].to_pylist()) == {derived.source_id}
        (rid_col,) = _prefixed(d_table, "_tag_record_id")
        assert len(set(d_table[rid_col].to_pylist())) == 5

    def test_every_data_column_has_a_token_naming_the_derived_source(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        table = derived.as_table(all_info=True)
        assert set(_prefixed(table, "_source_")) == {
            "_source_experiment_start_timestamp",
            "_source_task_id",
            "_source_session_start",
        }
        (rid_col,) = _prefixed(table, "_tag_record_id")
        assert (
            table["_source_session_start"][0].as_py()
            == f"{derived.source_id}::{table[rid_col][0].as_py()}::session_start"
        )
        assert (
            table["_source_task_id"][4].as_py()
            == f"{derived.source_id}::{table[rid_col][4].as_py()}::task_id"
        )

    def test_record_id_column_gives_value_based_tokens(self):
        derived = DerivedSource(
            _experiment(),
            tags_as_data=COPY,
            source_id="exp",
            record_id_columns="experiment_start_timestamp",
        )
        table = derived.as_table(all_info=True)
        first = table["experiment_start_timestamp"][0].as_py()
        assert (
            table["_source_task_id"][0].as_py()
            == f'derived_v1:exp::{{"experiment_start_timestamp":{first}}}::task_id'
        )

    def test_equals_the_hand_written_recipe_with_the_same_source_id(self):
        raw = _experiment_table()
        raw = raw.append_column(
            raw.schema.field("session_start_datetime").with_name("session_start"),
            raw["session_start_datetime"],
        )
        recipe = ArrowTableSource(
            raw, tag_columns=EXPERIMENT_KEYS, tag_only_columns=True, source_id="exp"
        )
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="exp", record_id_columns=()
        )
        r_table = recipe.as_table(columns={"source": True, "system_tags": True})
        d_table = derived.as_table(columns={"source": True, "system_tags": True})
        assert d_table.column_names == r_table.column_names
        # The same Arrow types and nullability (a copy keeps its tag's exact type).
        assert d_table.schema.equals(r_table.schema), "schema mismatch"
        # The same rows, system tags and tokens, but for the kind part of the source
        # id, which names the source that read them (ITL-1425).
        for name in d_table.column_names:
            values = r_table.column(name).to_pylist()
            if name.startswith(("_tag_source_id", "_source_")):
                values = [
                    v.replace("arrow_table_v1:", "derived_v1:", 1) for v in values
                ]
            assert d_table.column(name).to_pylist() == values, name
        assert derived.pipeline_hash() == recipe.pipeline_hash()


class _SourceWithoutSystemTags(DictSource):
    """An origin that returns user columns even when system tags are requested."""

    def as_table(self, *, columns=None, all_info=False) -> pa.Table:
        return super().as_table()

    def head(self, n=10, *, columns=None, all_info=False):
        return super().head(n)


class _SourceWithRepeatedLineage(DictSource):
    """An origin that presents both rows with the first row's record ID."""

    @staticmethod
    def _repeat_lineage(table: pa.Table) -> pa.Table:
        names = _prefixed(table, "_tag_record_id")
        if not names or table.num_rows == 0:
            return table
        (name,) = names
        field = table.schema.field(name)
        record_id = table[name][0].as_py()
        return table.set_column(
            table.schema.get_field_index(name),
            field,
            pa.array([record_id] * table.num_rows, type=field.type),
        )

    def as_table(self, *, columns=None, all_info=False) -> pa.Table:
        return self._repeat_lineage(
            super().as_table(columns=columns, all_info=all_info)
        )

    def head(self, n=10, *, columns=None, all_info=False):
        view = super().head(n, columns=columns, all_info=all_info)
        return replace(view, table=self._repeat_lineage(view.table))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route", ["table", "head", "column_only_head", "nested_head", "preview", "async"]
)
@pytest.mark.parametrize(
    "key_columns",
    [None, (), ("cohort",), ("cohort", "id"), ("id", "cohort")],
    ids=["folded", "positional", "keyed", "cohort-id", "id-cohort"],
)
@pytest.mark.parametrize("problem", ["missing", "repeated"])
async def test_source_lineage_is_required_for_every_key_policy(
    problem: str, key_columns: tuple[str, ...] | None, route: str
) -> None:
    if problem == "missing":
        origin = _SourceWithoutSystemTags(
            [{"id": 1, "cohort": "a", "x": 5}],
            tag_columns=["id", "cohort"],
            tag_only_columns=True,
        )
        expected_error = "no complete system-tag pair"
    else:
        origin = _SourceWithRepeatedLineage(
            [{"id": 1, "cohort": "a", "x": 5}, {"id": 2, "cohort": "b", "x": 7}],
            record_id_columns=["id"],
            source_id="history",
            tag_columns=["id", "cohort"],
            tag_only_columns=True,
        )
        history = origin.as_table(columns={"system_tags": True})
        (record_column,) = _prefixed(history, "_tag_record_id")
        assert history[record_column].to_pylist() == ['{"id":1}'] * 2
        expected_error = "not uniquely identified by their system tags"

    derived = DerivedSource(
        origin,
        tags_as_data={"cohort": "cohort_copy"},
        source_id="derived",
        record_id_columns=key_columns,
    )
    if route == "preview":
        assert expected_error in derived._repr_html_()
        return

    with pytest.raises(RowIdentifierError, match=expected_error):
        if route == "table":
            derived.as_table()
        elif route == "head":
            derived.head(1)
        elif route == "column_only_head":
            derived.head(0)
        elif route == "nested_head":
            DerivedSource(
                derived, source_id="nested", tags_as_data={"cohort": "cohort_again"}
            ).head(1)
        else:
            await anext(derived.async_iter_data())


class TestIdentity:
    def test_explicit_position_has_a_distinct_content_identity(self):
        origin = _experiment()
        folded = DerivedSource(origin, tags_as_data=COPY, source_id="exp")
        positional = DerivedSource(
            origin, tags_as_data=COPY, source_id="exp", record_id_columns=()
        )
        assert folded.source_id == positional.source_id
        assert folded.pipeline_hash() == positional.pipeline_hash()
        assert folded.content_hash() != positional.content_hash()
        database = InMemoryArrowDatabase()
        assert CachedSource(folded, cache_database=database).cache_path != (
            CachedSource(positional, cache_database=database).cache_path
        )
        with pytest.raises(SourceSlotNameCollisionError):
            with PipelineJob(name="twice", database=database):
                SelectDataColumns(["session_start"])(folded, label="folded")
                SelectDataColumns(["session_start"])(positional, label="positional")

    def test_pipeline_hash_is_schema_only(self):
        a = DerivedSource(
            _experiment("a"), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        b = DerivedSource(
            _experiment("b"), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        assert a.pipeline_hash() == b.pipeline_hash()
        assert a.pipeline_hash() != _experiment("a").pipeline_hash()

    def test_content_hash_follows_source_id_and_mapping(self):
        """A given source id is an address: the origin enters only through the schema."""
        base = DerivedSource(_experiment(), tags_as_data=COPY, source_id="exp")
        same_name_other_rows = DerivedSource(
            _experiment("other"), tags_as_data=COPY, source_id="exp"
        )
        assert same_name_other_rows.content_hash() == base.content_hash()
        renamed = DerivedSource(_experiment(), tags_as_data=COPY, source_id="exp2")
        assert renamed.content_hash() != base.content_hash()
        remapped = DerivedSource(
            _experiment(),
            tags_as_data={"session_start_datetime": "t0"},
            source_id="exp",
        )
        assert remapped.content_hash() != base.content_hash()
        assert base.content_hash() != _experiment().content_hash()

    def test_content_hash_is_the_root_source_rule_plus_the_mapping(self):
        """The identity structure is the root source rule followed by the sorted mapping."""
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        # identity_structure is the non-public entry point this test is about: the
        # structure is the root source rule followed by the sorted mapping items.
        # The schema enters as the hashes of its Arrow tag and data schemas (ITL-640).
        tag_schema, data_schema = derived.output_schema()
        arrow_tag, arrow_data = derived.as_table().schema, derived.as_table().schema
        schema_identity = arrow_schema_identity(
            pa.schema([arrow_tag.field(name) for name in tag_schema]),
            pa.schema([arrow_data.field(name) for name in data_schema]),
            derived.data_context,
        )
        assert derived.identity_structure() == (
            derived.source_id,  # the kind part names the kind; no class name (ITL-1425)
            schema_identity,
            (),  # the key columns: none, rows are named by position (ITL-1154)
            ("tags_as_data", tuple(sorted(COPY.items()))),
            # the record ids are the lineage fold, a policy of its own (ITL-1564)
            ("record_id_policy", "lineage_fold"),
        )

    def test_mappings_with_one_schema_have_different_content_hashes(self):
        """Two mappings with one schema and one source_id still differ in content hash (ITL-1000)."""
        # ITL-1000: two tag columns of one type copied to one name give one schema
        # but different values, so with one explicit source_id the mapping must tell
        # the sources apart.
        table = pa.table(
            {
                "a": pa.array([1, 2], pa.int64()),
                "b": pa.array([3, 4], pa.int64()),
                "x": pa.array([0.5, 1.5], pa.float64()),
            }
        )
        base = ArrowTableSource(
            table, tag_columns=["a", "b"], tag_only_columns=True, source_id="two_tags"
        )
        from_a = DerivedSource(base, source_id="same", tags_as_data={"a": "k"})
        from_b = DerivedSource(base, source_id="same", tags_as_data={"b": "k"})
        assert from_a.output_schema() == from_b.output_schema()
        assert from_a.source_id == from_b.source_id
        assert from_a.pipeline_hash() == from_b.pipeline_hash()
        assert from_a.content_hash() != from_b.content_hash()
        # The copies hold different values, and record ids (from the source id and
        # row position) are equal.
        ta, tb = from_a.as_table(), from_b.as_table()
        assert ta.column("k").to_pylist() != tb.column("k").to_pylist()
        ca, cb = (
            from_a.as_table(columns=ColumnConfig(system_tags=True)),
            from_b.as_table(columns=ColumnConfig(system_tags=True)),
        )
        (rid_a,) = _prefixed(ca, "_tag_record_id")
        (rid_b,) = _prefixed(cb, "_tag_record_id")
        assert ca.column(rid_a).to_pylist() == cb.column(rid_b).to_pylist()

    def test_mapping_order_does_not_change_content_hash(self):
        """The mapping enters the identity sorted, so its order does not matter."""
        a = DerivedSource(
            _experiment(),
            source_id="s",
            tags_as_data={"subject_id": "p", "experiment_index": "q"},
        )
        b = DerivedSource(
            _experiment(),
            source_id="s",
            tags_as_data={"experiment_index": "q", "subject_id": "p"},
        )
        assert a.content_hash() == b.content_hash()


# ---------------------------------------------------------------------------
# Downstream use
# ---------------------------------------------------------------------------


class TestDownstream:
    def test_elapsed_time_pod_then_join_with_session(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        onsets = onset_s.pod(
            derived.select_data_columns(["session_start", "experiment_start_timestamp"])
        )
        joined = Join()(onsets, _session())
        tag_keys, data_keys = joined.keys()
        assert tag_keys == tuple(EXPERIMENT_KEYS)
        assert set(data_keys) == {"onset_s", "booth"}
        table = joined.as_table()
        assert table.num_rows == 5
        got = {
            (r["subject_id"], r["session_start_datetime"], r["experiment_index"]): (
                r["onset_s"],
                r["booth"],
            )
            for r in table.to_pylist()
        }
        assert got == {
            ("m1", S1, 0): (60.0, "A"),
            ("m1", S1, 1): (900.0, "A"),
            ("m1", S2, 0): (120.0, "B"),
            ("m1", S2, 1): (1500.0, "B"),
            ("m2", S3, 0): (30.0, "A"),
        }

    def test_join_with_the_original_needs_distinct_data_columns(self):
        origin = _experiment()
        derived = DerivedSource(
            origin, tags_as_data=COPY, source_id="with_tags_as_data"
        )
        with pytest.raises(InputValidationError):
            Join()(derived, origin)
        joined = Join()(derived.select_data_columns(["session_start"]), origin)
        assert joined.as_table().num_rows == 5

    def test_copy_is_plain_data_downstream(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        renamed = derived.map_data({"session_start": "t0"})
        assert renamed.keys()[0] == tuple(EXPERIMENT_KEYS)
        assert "t0" in renamed.keys()[1]


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


class TestValidation:
    def test_unknown_tag(self):
        with pytest.raises(InputValidationError, match="no_such_tag"):
            DerivedSource(
                _experiment(),
                tags_as_data={"no_such_tag": "x"},
                source_id="with_tags_as_data",
            )

    def test_a_data_column_is_not_a_tag(self):
        with pytest.raises(InputValidationError, match="task_id"):
            DerivedSource(
                _experiment(),
                tags_as_data={"task_id": "x"},
                source_id="with_tags_as_data",
            )

    def test_new_name_equal_to_a_tag(self):
        with pytest.raises(InputValidationError, match="subject_id"):
            DerivedSource(
                _experiment(),
                tags_as_data={"session_start_datetime": "subject_id"},
                source_id="with_tags_as_data",
            )

    def test_new_name_equal_to_a_data_column(self):
        with pytest.raises(InputValidationError, match="task_id"):
            DerivedSource(
                _experiment(),
                tags_as_data={"session_start_datetime": "task_id"},
                source_id="with_tags_as_data",
            )

    def test_two_tags_copied_to_one_name(self):
        with pytest.raises(InputValidationError, match="'x'"):
            DerivedSource(
                _experiment(),
                tags_as_data={"session_start_datetime": "x", "subject_id": "x"},
                source_id="with_tags_as_data",
            )

    def test_reserved_name(self):
        with pytest.raises(
            InputValidationError, match="'_hidden'.*'_private'.*reserved for Orcapod"
        ):
            DerivedSource(
                _experiment(),
                tags_as_data={
                    "session_start_datetime": "_hidden",
                    "subject_id": "_private",
                },
                source_id="with_tags_as_data",
            )

    def test_source_origin_needs_tags_as_data(self):
        with pytest.raises(TypeError, match="tags_as_data"):
            DerivedSource(_experiment())

    def test_empty_mapping_re_roots_a_source_unchanged(self):
        origin = _experiment()
        derived = DerivedSource(origin, tags_as_data={}, source_id="with_tags_as_data")
        assert derived.keys() == origin.keys()
        assert derived.as_table().equals(origin.as_table())
        assert derived.source_id == "derived_v1:with_tags_as_data"

    def test_record_id_column_needs_tags_as_data(self):
        job = _upper_job()
        with pytest.raises(ValueError, match="record_id_columns"):
            DerivedSource(job.nodes["upper"], record_id_columns="task_upper")


# ---------------------------------------------------------------------------
# PipelineJob, orchestrators, save and load, stores
# ---------------------------------------------------------------------------


def _make_probe_db(path: Path) -> str:
    """Create a SQLite file with a three-row ``probe`` table and return its path."""
    with closing(sqlite3.connect(path)) as conn:
        conn.execute(
            "CREATE TABLE probe (probe_id TEXT NOT NULL, name TEXT NOT NULL, "
            "channels INTEGER, PRIMARY KEY (probe_id, name))"
        )
        conn.executemany(
            "INSERT INTO probe VALUES (?, ?, ?)",
            [("p1", "alpha", 32), ("p2", "beta", 64), ("p3", "gamma", None)],
        )
        conn.commit()
    return str(path)


def _probe_job(db_path: str, name: str = "probes") -> PipelineJob:
    """Return a job that copies the ``name`` key into data and measures its length."""
    job = PipelineJob(name=name, database=InMemoryArrowDatabase())
    with job:
        derived = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data={"name": "name_copy"},
            source_id="with_tags_as_data",
        )
        name_length.pod(derived.select_data_columns(["name_copy"]), label="len")
    return job


class TestPipelineJob:
    @pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator()])
    def test_sync_and_async_runs_give_the_same_rows(self, tmp_path, orchestrator):
        job = _probe_job(_make_probe_db(tmp_path / "fixture.db"))
        job.run(orchestrator=orchestrator)
        node = job.nodes["len"]
        assert node.keys() == (("probe_id", "name"), ("n",))
        rows = {r["name"]: r["n"] for r in node.as_table().to_pylist()}
        assert rows == {"alpha": 5, "beta": 4, "gamma": 5}

    def test_origin_and_derived_source_in_one_job(self, tmp_path):
        db_path = _make_probe_db(tmp_path / "fixture.db")
        job = PipelineJob(name="both", database=InMemoryArrowDatabase())
        with job:
            probe = SQLiteTableSource(db_path, "probe", tag_only_columns=True)
            derived = DerivedSource(
                probe, tags_as_data={"name": "name_copy"}, source_id="with_tags_as_data"
            )
            lengths = name_length.pod(
                derived.select_data_columns(["name_copy"]), label="len"
            )
            Join()(lengths, probe, label="back")
        job.run()
        # A slot is named by its source's name, the id without the kind part.
        assert set(job.sources) == {f"{db_path}:main.probe", derived.source_name}
        assert job.nodes["back"].as_table().num_rows == 3

    def test_saved_job_reloads_the_derived_source(self, tmp_path):
        job = _probe_job(_make_probe_db(tmp_path / "fixture.db"))
        job.run()
        (source_name,) = job.sources
        original = job.sources[source_name]
        assert isinstance(original, DerivedSource)
        path = tmp_path / "job.json"
        job.save(path)

        loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert loaded.unbound_sources == []
        reloaded = loaded.sources[source_name]
        assert isinstance(reloaded, DerivedSource)
        assert reloaded.keys() == (("probe_id", "name"), ("channels", "name_copy"))
        assert reloaded.source_id == original.source_id
        assert reloaded.content_hash() == original.content_hash()
        assert reloaded.as_table(all_info=True).equals(original.as_table(all_info=True))
        assert loaded.nodes["len"].pipeline_hash() == job.nodes["len"].pipeline_hash()
        # The node identities include the mapping through the source's content hash.
        assert loaded.nodes["len"].content_hash() == job.nodes["len"].content_hash()

    def test_config_round_trip_keeps_an_explicit_source_id(self, tmp_path):
        db_path = _make_probe_db(tmp_path / "fixture.db")
        derived = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data={"name": "name_copy"},
            source_id="probe_named",
            record_id_columns="name",
        )
        config = derived.to_config()
        assert config["source_type"] == "derived"
        assert config["tags_as_data"] == {"name": "name_copy"}
        rebuilt = DerivedSource.from_config(config)
        assert config["source_name"] == "probe_named"
        assert config["source_version"] == DerivedSource.SOURCE_VERSION
        assert rebuilt.source_id == "derived_v1:probe_named"
        assert rebuilt.content_hash() == derived.content_hash()
        assert rebuilt.as_table(all_info=True).equals(derived.as_table(all_info=True))

    def test_not_reloadable_when_the_origin_is_not(self, tmp_path):
        job = PipelineJob(name="memory", database=InMemoryArrowDatabase())
        with job:
            derived = DerivedSource(
                _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
            )
            onset_s.pod(
                derived.select_data_columns(
                    ["session_start", "experiment_start_timestamp"]
                ),
                label="onset",
            )
        job.run()
        path = tmp_path / "job.json"
        job.save(path)
        loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert loaded.unbound_sources == [derived.source_name]


class TestStore:
    def test_job_store_holds_nothing_for_the_source_and_cached_saves_it(self):
        derived = DerivedSource(
            _experiment(), tags_as_data=COPY, source_id="with_tags_as_data"
        )
        db = InMemoryArrowDatabase()
        cached = derived.cached(db)
        # A hash inside a path is the bare digest (ITL-945); the layout is last (ITL-944).
        assert cached.cache_path == (
            "source",
            f"node:{derived.content_hash().to_hex()}",
            "sdb_v2",
        )
        assert db.get_all_records(cached.cache_path) is None
        table = cached.as_table()
        assert table.num_rows == 5
        assert table["session_start"].equals(table["session_start_datetime"])
        stored = db.get_all_records(cached.cache_path)
        assert stored is not None and stored.num_rows == 5
        assert cached.keys() == derived.keys()


# ---------------------------------------------------------------------------
# Job-node origins and zero rows
# ---------------------------------------------------------------------------


@function_pod(output_keys="task_upper")
def task_upper(task_id: str) -> str:
    """Return the task id in upper case."""
    return task_id.upper()


def _upper_job() -> PipelineJob:
    """Return a job with one function node, ``upper``, over the ``experiment`` table."""
    job = PipelineJob(name="stage1", database=InMemoryArrowDatabase())
    with job:
        task_upper.pod(_experiment().select_data_columns(["task_id"]), label="upper")
    return job


class TestNodeOrigin:
    def test_zero_rows_with_the_full_schema_before_the_node_has_run(self):
        job = _upper_job()
        derived = job.nodes["upper"].stored_source(
            tags_as_data=COPY, source_id="with_tags_as_data"
        )
        assert derived.keys() == (
            tuple(EXPERIMENT_KEYS),
            ("task_upper", "session_start"),
        )
        table = derived.as_table(all_info=True)
        assert table.num_rows == 0
        assert table.schema.field("session_start").type == TS
        assert len(_prefixed(table, "_tag_")) == 2

    def test_rows_appear_on_the_same_object_after_the_run(self):
        job = _upper_job()
        derived = job.nodes["upper"].stored_source(
            tags_as_data=COPY, source_id="with_tags_as_data"
        )
        assert derived.as_table().num_rows == 0
        job.run()
        table = derived.as_table()
        assert table.num_rows == 5
        assert table["session_start"].equals(table["session_start_datetime"])
        assert sorted(table["task_upper"].to_pylist()) == ["FV", "FV", "FV", "FV", "GZ"]

    def test_zero_row_and_filled_tables_have_the_same_columns(self):
        # Column names only: before a node has run, its Arrow types are known only
        # through its Python schema (as for the plain form), so a narrow type such
        # as uint32 shows as int64 until the node has rows. Tracked with ITL-956.
        job = _upper_job()
        node = job.nodes["upper"]
        empty = node.stored_source(
            tags_as_data=COPY, source_id="with_tags_as_data"
        ).as_table(all_info=True)
        job.run()
        filled = node.stored_source(
            tags_as_data=COPY, source_id="with_tags_as_data"
        ).as_table(all_info=True)
        assert empty.column_names == filled.column_names
        assert filled.schema.field("experiment_index").type == pa.uint32()

    def test_stored_source_uses_the_job_default_with_tags_as_data(self):
        node = _upper_job().nodes["upper"]
        copied = node.stored_source(tags_as_data=COPY)
        assert copied.source_id == node.stored_source().source_id
        assert (
            copied.source_id == f"derived_v1:stage1:{node.content_hash().to_string()}"
            f":{node.node_hash().to_string()}"
        )
        assert copied.to_config()["source_name_given"] is False

    def test_stored_source_passes_the_source_id_through(self):
        node = _upper_job().nodes["upper"]
        for given in ("upper_with_start", "stage1.upper"):
            derived = node.stored_source(tags_as_data=COPY, source_id=given)
            assert derived.source_id == f"derived_v1:{given}"

    def test_feeds_a_second_job(self):
        job = _upper_job()
        job.run()
        stage2 = PipelineJob(name="stage2", database=InMemoryArrowDatabase())
        with stage2:
            derived = job.nodes["upper"].stored_source(
                tags_as_data=COPY, source_id="with_tags_as_data"
            )
            Join()(
                derived.select_data_columns(["session_start"]), _session(), label="j"
            )
        stage2.run()
        assert stage2.nodes["j"].as_table().num_rows == 5

    def test_plain_stored_source_reads_the_origin_schema(self):
        job = _upper_job()
        job.run()
        node = job.nodes["upper"]
        plain = node.stored_source()
        assert plain.keys() == node.keys()
        assert plain.source_id == (
            f"derived_v1:stage1:{node.content_hash().to_string()}"
            f":{node.node_hash().to_string()}"
        )
        assert len(_prefixed(plain.as_table(all_info=True), "_tag_")) == 2


class TestZeroRowOrigin:
    def test_zero_row_source_origin(self):
        schema = pa.schema(
            [
                pa.field("k", pa.large_string(), nullable=False),
                pa.field("x", pa.int64(), nullable=False),
            ]
        )
        origin = DictSource(
            data=[],
            tag_columns=["k"],
            tag_only_columns=True,
            data_schema=schema,
            source_id="empty",
        )
        derived = DerivedSource(
            origin, tags_as_data={"k": "k_copy"}, source_id="with_tags_as_data"
        )
        assert derived.keys() == (("k",), ("x", "k_copy"))
        table = derived.as_table(all_info=True)
        assert table.num_rows == 0
        copy_field = table.schema.field("k_copy")
        assert copy_field.type == pa.large_string()
        assert copy_field.nullable is False
        assert list(derived.iter_data()) == []


# ── the order of the mapping (ITL-1271) ─────────────────────────────────────


@pytest.mark.parametrize("roles", ["plain", "data_tags", "mixed"])
def test_the_order_of_the_mapping_changes_nothing_not_even_the_column_order(
    roles: str,
) -> None:
    """Three copies in every mapping order: one identity, one table, copies in name order.

    The mapping names a set of copies: its identity was already sorted; the copies are
    placed after the origin's data columns in the order of their new names, so the
    mapping's order changes neither the columns nor their order (ITL-1271).
    """
    origin = make_source(MAIN, Arrangement(MAIN.tags, TAGS_FIRST, roles))
    # The new names sort in another order than the tags they copy.
    items = (("t1", "z1"), ("t2", "y2"), ("t3", "x3"))
    results = set()
    for order in itertools.permutations(items):
        source = DerivedSource(
            origin, tags_as_data=dict(order), source_id="with_tags_as_data"
        )
        tag_keys, data_keys = source.keys()
        assert data_keys[-3:] == ("x3", "y2", "z1")
        table = source.as_table(all_info=True)
        results.add(
            (
                source.content_hash().to_string(),
                source.pipeline_hash().to_string(),
                tag_keys,
                data_keys,
                tuple(table.column_names),
                tuple(map(str, table.to_pylist())),
            )
        )
    assert len(results) == 1


@pytest.mark.parametrize("roles", ["plain", "data_tags", "mixed"])
def test_the_exported_config_is_a_copy_in_new_name_order(roles: str) -> None:
    """``to_config()`` gives a copy of the mapping, in the order of the new names.

    Editing the exported mapping (reordering or dropping its entries) changes neither
    the source's config nor its columns, in every mapping order.
    """
    origin = make_source(MAIN, Arrangement(MAIN.tags, TAGS_FIRST, roles))
    items = (("t1", "z1"), ("t2", "y2"), ("t3", "x3"))
    for order in itertools.permutations(items):
        source = DerivedSource(
            origin, tags_as_data=dict(order), source_id="with_tags_as_data"
        )
        before = source.keys()
        exported = source.to_config()["tags_as_data"]
        assert list(exported.items()) == [("t3", "x3"), ("t2", "y2"), ("t1", "z1")]
        exported.pop("t3")
        exported["t3"] = "x3"  # now last: another order, same entries
        exported.pop("t2")
        assert source.to_config()["tags_as_data"] == dict(
            [("t3", "x3"), ("t2", "y2"), ("t1", "z1")]
        )
        assert list(source.to_config()["tags_as_data"]) == ["t3", "t2", "t1"]
        assert source.keys() == before


# ---------------------------------------------------------------------------
# A required source id (ITL-1313)
# ---------------------------------------------------------------------------


def _function_node():
    """The ``upper`` function node over the ``experiment`` table."""
    return _upper_job().nodes["upper"]


def _operator_node():
    """An operator node that stores its rows (``LOG``) over the ``experiment`` table."""
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns
    from orcapod.types import CacheMode

    return OperatorJobNode(
        operator=SelectDataColumns(["task_id", "experiment_start_timestamp"]),
        input_streams=(_experiment(),),
        pipeline_database=InMemoryArrowDatabase(),
        cache_mode=CacheMode.LOG,
    )


SEVERAL = {"session_start_datetime": "session_start", "subject_id": "subject"}
SEVERAL_REVERSED = dict(reversed(list(SEVERAL.items())))


@pytest.mark.parametrize(
    "make_node", [_function_node, _operator_node], ids=["function", "operator"]
)
class TestNamedSourceIdOnNodes:
    @pytest.mark.parametrize("given", ["first_name", "second.name"])
    def test_stored_source_uses_the_source_id_as_given(self, make_node, given):
        node = make_node()
        node.run()
        derived = node.stored_source(tags_as_data=SEVERAL, source_id=given)
        full = f"derived_v1:{given}"
        assert derived.source_name == given
        assert derived.source_id == full
        table = derived.as_table(all_info=True)
        assert table.num_rows == 5
        (sid_col,) = _prefixed(table, "_tag_source_id")
        assert set(table[sid_col].to_pylist()) == {full}
        for copy in ("session_start", "subject"):
            tokens = table[f"_source_{copy}"].to_pylist()
            assert all(t.split("::")[0] == full for t in tokens)

    def test_mapping_order_changes_nothing(self, make_node):
        node = make_node()
        node.run()
        a = node.stored_source(tags_as_data=SEVERAL, source_id="copies")
        b = node.stored_source(tags_as_data=SEVERAL_REVERSED, source_id="copies")
        assert a.keys() == b.keys()
        assert a.content_hash() == b.content_hash()
        assert a.as_table(all_info=True).equals(b.as_table(all_info=True))


PROBE_COPIES = {"name": "name_copy", "probe_id": "probe_copy"}
PROBE_COPIES_REVERSED = dict(reversed(list(PROBE_COPIES.items())))


class TestRequiredSourceIdConfig:
    @pytest.mark.parametrize(
        "mapping", [PROBE_COPIES, PROBE_COPIES_REVERSED], ids=["given", "reversed"]
    )
    def test_config_round_trip_keeps_the_source_id(self, tmp_path, mapping):
        db_path = _make_probe_db(tmp_path / "fixture.db")
        derived = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data=mapping,
            source_id="probe_copies",
        )
        config = derived.to_config()
        assert config["source_name"] == "probe_copies"
        rebuilt = DerivedSource.from_config(config)
        assert rebuilt.source_id == "derived_v1:probe_copies"
        assert rebuilt.content_hash() == derived.content_hash()
        assert rebuilt.as_table(all_info=True).equals(derived.as_table(all_info=True))

    def test_a_config_without_a_source_id_is_refused(self, tmp_path, monkeypatch):
        db_path = _make_probe_db(tmp_path / "fixture.db")
        config = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data=PROBE_COPIES,
            source_id="probe_copies",
        ).to_config()
        config["source_name"] = None

        def refuse(*_args, **_kwargs):
            raise AssertionError("the origin was rebuilt")

        import orcapod.pipeline.serialization as serialization

        monkeypatch.setattr(serialization, "resolve_source_from_config", refuse)
        with pytest.raises(ValueError, match="needs a source_id"):
            DerivedSource.from_config(config)


@function_pod(output_keys="m")
def probe_id_length(probe_copy: str) -> int:
    """Return the length of the copied probe id."""
    return len(probe_copy)


def _two_copies_job(db_path: str) -> PipelineJob:
    """A job over two tags_as_data sources of one table, ``copies_a`` and ``copies_b``."""
    job = PipelineJob(name="two_copies", database=InMemoryArrowDatabase())
    with job:
        by_name = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data={"name": "name_copy"},
            source_id="copies_a",
        )
        by_probe = DerivedSource(
            SQLiteTableSource(db_path, "probe", tag_only_columns=True),
            tags_as_data={"probe_id": "probe_copy"},
            source_id="copies_b",
        )
        name_length.pod(by_name.select_data_columns(["name_copy"]), label="len")
        probe_id_length.pod(by_probe.select_data_columns(["probe_copy"]), label="plen")
    return job


def _saved(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    import json

    job = _two_copies_job(_make_probe_db(tmp_path / "fixture.db"))
    path = tmp_path / "job.json"
    job.save(path)
    return path, json.loads(path.read_text())


def _write(path: Path, data: dict[str, Any]) -> None:
    import json

    path.write_text(json.dumps(data))


class TestLoadRefusesASavedTagsAsDataSourceWithoutASourceId:
    """An invalid saved config is refused by ``PipelineJob.load`` (ITL-1313)."""

    @pytest.mark.parametrize("how", ["absent", "null"])
    @pytest.mark.parametrize(
        "broken", [("copies_a",), ("copies_b",), ("copies_a", "copies_b")]
    )
    def test_refused_at_load(self, tmp_path, how, broken):
        path, data = _saved(tmp_path)
        sources = data["bindings"]["sources"]
        assert set(sources) == {"copies_a", "copies_b"}
        for name in broken:
            if how == "absent":
                del sources[name]["source_name"]
            else:
                sources[name]["source_name"] = None
        _write(path, data)
        with pytest.raises(ValueError, match="needs a source_id") as raised:
            PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert str(path) in str(raised.value)

    def test_refused_in_a_derived_origin(self, tmp_path):
        """A tags_as_data origin of a saved derived source is checked too."""
        db_path = _make_probe_db(tmp_path / "fixture.db")
        job = PipelineJob(name="nested", database=InMemoryArrowDatabase())
        with job:
            inner = DerivedSource(
                SQLiteTableSource(db_path, "probe", tag_only_columns=True),
                tags_as_data={"name": "name_copy"},
                source_id="inner",
            )
            outer = DerivedSource(
                inner, tags_as_data={"probe_id": "probe_copy"}, source_id="outer"
            )
            name_length.pod(outer.select_data_columns(["name_copy"]), label="len")
        path = tmp_path / "job.json"
        job.save(path)
        import json

        data = json.loads(path.read_text())
        data["bindings"]["sources"]["outer"]["origin"]["source_name"] = None
        _write(path, data)
        with pytest.raises(ValueError, match="needs a source_id"):
            PipelineJob.load(path, database=InMemoryArrowDatabase())

    @pytest.mark.parametrize("shape", ["cached", "derived_over_cached"])
    def test_refused_inside_a_cached_source(self, tmp_path, shape):
        """A tags_as_data config under a cached source's inner_source is checked too."""
        import json

        db_path = _make_probe_db(tmp_path / "fixture.db")
        job = PipelineJob(name="cached", database=InMemoryArrowDatabase())
        with job:
            inner = DerivedSource(
                SQLiteTableSource(db_path, "probe", tag_only_columns=True),
                tags_as_data={"name": "name_copy"},
                source_id="inner",
            )
            cached = inner.cached(InMemoryArrowDatabase())
            if shape == "cached":
                top = cached
                name_length.pod(top.select_data_columns(["name_copy"]), label="len")
            else:
                top = DerivedSource(
                    cached, tags_as_data={"probe_id": "probe_copy"}, source_id="outer"
                )
                name_length.pod(top.select_data_columns(["name_copy"]), label="len")
        path = tmp_path / "job.json"
        job.save(path)
        data = json.loads(path.read_text())
        (binding,) = data["bindings"]["sources"].values()
        nested = binding if shape == "cached" else binding["origin"]
        nested["inner_source"]["source_name"] = None
        _write(path, data)
        with pytest.raises(ValueError, match="needs a source_id") as raised:
            PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert str(path) in str(raised.value)

    def test_control_both_ids_present_loads_bound(self, tmp_path):
        path, _ = _saved(tmp_path)
        loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert loaded.unbound_sources == []
        assert set(loaded.sources) == {"copies_a", "copies_b"}

    def test_control_an_unavailable_source_still_loads_unbound(self, tmp_path):
        path, _ = _saved(tmp_path)
        (tmp_path / "fixture.db").unlink()
        loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert sorted(loaded.unbound_sources) == ["copies_a", "copies_b"]
