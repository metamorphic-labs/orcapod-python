"""A derived source's record-id policy, column layout and stored-version ties (ITL-1564).

* The record-id policy is part of the content hash, so a cache kept under it (its
  automatic ``CachedSource`` path) never mixes rows of two policies, such as the
  positional ids an earlier version wrote and the lineage fold.
* Tag copies keep the origin's column layout and append the copies in the order of
  their new names, on the sync and the async path, in a fresh and in an existing cache.
* Two stored versions of one function lineage that share the recording time and the
  result id are refused, naming the lineage and both candidates.
"""

from __future__ import annotations

import datetime as dt
import itertools
import warnings
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes import function_node
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.sources import DerivedSource, DictSource
from orcapod.core.sources import derived_source as derived_source_module
from orcapod.core.streams.view import ViewStatus
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import RowIdentifierError
from orcapod.operators import MapData
from orcapod.types import CacheMode
from orcapod.utils import arrow_utils

from ..conftest import double
from ..operators.several_items import (
    INTERLEAVED,
    LAYOUTS,
    MAIN,
    ROLES,
    Arrangement,
    make_source,
)

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")


def _record_ids(table: pa.Table) -> list[str]:
    (column,) = [c for c in table.column_names if c.startswith("_tag_record_id::")]
    return [str(value) for value in table[column].to_pylist()]


@pytest.mark.parametrize("source_info", [False, True])
@pytest.mark.parametrize("n", [0, 1])
@pytest.mark.parametrize("origin_kind", ["source", "job"])
def test_short_derived_preview_only_builds_requested_source_tokens(
    monkeypatch: pytest.MonkeyPatch, source_info: bool, n: int, origin_kind: str
) -> None:
    if origin_kind == "job":
        origin = _logged_map_node(InMemoryArrowDatabase(), nrows=5)
    else:
        origin = DictSource(
            data=[{"k": k, "l": k % 2, "a": k + 10, "b": k + 20} for k in range(5)],
            tag_columns=["k", "l"],
            tag_only_columns=True,
            source_id="origin",
        )
        _ = origin.as_table()
    copies = {"k": "k_copy", "l": "l_copy"}
    derived = DerivedSource(origin, source_id="derived", tags_as_data=copies)
    columns = {"source": source_info, "system_tags": True}
    expected = derived.as_table(columns=columns).slice(0, n)
    preview = DerivedSource(origin, source_id="derived", tags_as_data=copies)
    row_counts: list[int] = []
    add_source_info = arrow_utils.add_source_info
    fold = arrow_utils.fold_system_tag_values
    fold_count = 0

    def counted(table: pa.Table, *args: Any, **kwargs: Any) -> pa.Table:
        if table.num_rows:
            row_counts.append(table.num_rows)
        return add_source_info(table, *args, **kwargs)

    def counted_fold(values: Sequence[object], *, label: str) -> str:
        nonlocal fold_count
        if label == derived_source_module.DERIVED_ROW_FOLD_LABEL:
            fold_count += 1
        return fold(values, label=label)

    monkeypatch.setattr(arrow_utils, "add_source_info", counted)
    monkeypatch.setattr(arrow_utils, "fold_system_tag_values", counted_fold)
    head = preview.head(n, columns=columns)
    assert head.table.equals(expected)
    assert head.status is ViewStatus.ROWS
    assert head.total_rows == 5
    assert row_counts == ([n] if source_info and n else [])
    assert fold_count == n


@pytest.mark.parametrize("n", [0, 1])
def test_a_positional_preview_only_allocates_ids_for_displayed_rows(
    monkeypatch: pytest.MonkeyPatch, n: int
) -> None:
    origin = make_source(MAIN)
    _ = origin.as_table()
    source = DerivedSource(
        origin,
        source_id="derived",
        tags_as_data={"t1": "first_copy", "t2": "second_copy"},
        record_id_columns=(),
    )
    counts: list[int] = []
    row_identifiers = derived_source_module.row_identifiers

    def counted(table: pa.Table, key_columns: tuple[str, ...]) -> list[str]:
        identifiers = row_identifiers(table, key_columns)
        counts.append(len(identifiers))
        return identifiers

    monkeypatch.setattr(derived_source_module, "row_identifiers", counted)
    head = source.head(n, columns={"system_tags": True})
    assert head.total_rows == 6
    assert _record_ids(head.table) == [f"row_{i}" for i in range(n)]
    assert counts == [n]


# ── 1. the record-id policy is part of the identity ─────────────────────────


def _logged_map_node(
    database: InMemoryArrowDatabase, *, nrows: int = 1
) -> OperatorJobNode:
    """The review's job: a logged ``MapData`` over a keyed source, run once."""
    origin = DictSource(
        data=[
            {"k": i, "l": i + 1, "a": i * 10, "b": i * 20} for i in range(1, nrows + 1)
        ],
        tag_columns=["k", "l"],
        tag_only_columns=True,
        record_id_columns=["k", "l"],
        source_id="inputs",
    )
    job = PipelineJob(name=("group", "phase"), database=database)
    with job:
        _ = MapData({"b": "out"})(origin, label="map")
    node = job.nodes["map"]
    assert isinstance(node, OperatorJobNode)
    node.attach_databases(database.at(*job.name), cache_mode=CacheMode.LOG)
    job.run()
    return node


# The content hash the revision before ITL-1564 gave the named tag-copy derivation of
# ``_logged_map_node`` (``tags_as_data={"k": "k_copy", "l": "l_copy"}``,
# ``source_id="stored"``), and so the automatic cache path that revision wrote its
# positional rows to. The lineage fold must never read a table written there.
_PRE_FOLD_CONTENT_HEX = (
    "02476ba511f54568ec6393aa96fa2650e2e46b77b6d6e010430f010084926c56"
)


def test_a_cache_written_before_the_fold_is_never_read(tmp_path: Path) -> None:
    """An upgraded named tag-copy source opens a new cache, not the positional one.

    The table the earlier version wrote (positional ``row_0`` ids at the automatic
    path of its content hash) is reproduced exactly: the same rows under explicit
    positional ids, cached at that path. The folded source's automatic cache is at
    another path, reads one row with its folded id, and leaves the old table as it was.
    """
    node = _logged_map_node(InMemoryArrowDatabase())
    copies = {"k": "k_copy", "l": "l_copy"}
    cache_db = DeltaTableDatabase(tmp_path / "cache")

    positional = DerivedSource(
        node, tags_as_data=copies, source_id="stored", record_id_columns=()
    )
    old_path = ("source", f"node:{_PRE_FOLD_CONTENT_HEX}", "sdb_v2")
    scratch = InMemoryArrowDatabase()
    old_cache = positional.cached(scratch)
    assert _record_ids(old_cache.as_table(columns={"system_tags": True})) == ["row_0"]
    stored = scratch.get_all_records(
        old_cache.cache_path, record_id_column="_record_hash"
    )
    assert stored is not None
    cache_db.add_records(old_path, stored, record_id_column="_record_hash")
    cache_db.flush()

    folded = node.stored_source(tags_as_data=copies, source_id="stored")
    assert folded.content_hash().to_hex() != _PRE_FOLD_CONTENT_HEX
    cache = folded.cached(cache_db)
    assert cache.cache_path != old_path
    direct = _record_ids(folded.as_table(columns={"system_tags": True}))
    cached = _record_ids(cache.as_table(columns={"system_tags": True}))
    assert len(direct) == 1 and direct[0].startswith("derived_row_v1:")
    assert cached == direct

    reopened = cache_db.get_all_records(old_path, record_id_column="_record_hash")
    assert reopened is not None
    assert _record_ids(reopened) == ["row_0"]


@pytest.mark.parametrize("origin_kind", ["job_node", "source"])
def test_each_record_id_policy_has_its_own_content_hash_and_cache(
    origin_kind: str, tmp_path: Path
) -> None:
    """Folded, positional and keyed ids: three content hashes, three cache paths.

    Each policy's cache, opened on one database, holds only its own record ids, in
    whatever order the caches are filled.
    """
    if origin_kind == "job_node":
        origin = _logged_map_node(InMemoryArrowDatabase())
    else:
        origin = DictSource(
            data=[{"k": 1, "l": 2, "a": 10}, {"k": 2, "l": 1, "a": 20}],
            tag_columns=["k", "l"],
            tag_only_columns=True,
            record_id_columns=["k", "l"],
            source_id="inputs",
        )
    policies: dict[str, tuple[str, ...] | None] = {
        "folded": None,
        "positional": (),
        "keyed": ("l", "k"),
    }
    for order in itertools.permutations(policies):
        cache_db = DeltaTableDatabase(tmp_path / "-".join(order))
        hashes, paths, ids = {}, {}, {}
        for name in order:
            source = DerivedSource(
                origin,
                tags_as_data={"l": "l_copy", "k": "k_copy"},
                source_id="stored",
                record_id_columns=policies[name],
            )
            cache = source.cached(cache_db)
            hashes[name] = source.content_hash()
            paths[name] = cache.cache_path
            ids[name] = sorted(
                _record_ids(cache.as_table(columns={"system_tags": True}))
            )
            assert ids[name] == sorted(
                _record_ids(source.as_table(columns={"system_tags": True}))
            )
        assert len(set(hashes.values())) == 3
        assert len(set(paths.values())) == 3
        assert all(i.startswith("derived_row_v1:") for i in ids["folded"])
        assert all(i.startswith("row_") for i in ids["positional"])
        assert all(i.startswith("{") for i in ids["keyed"])


# ── 2. the origin's column layout ───────────────────────────────────────────

_COPIES = (("t1", "z1"), ("t2", "y2"), ("t3", "x3"))


@pytest.mark.asyncio
@pytest.mark.parametrize("roles", ROLES)
@pytest.mark.parametrize("layout", LAYOUTS)
async def test_tag_copies_keep_the_origin_layout_sync_and_async(
    roles: str, layout: str
) -> None:
    """The origin's columns keep its layout; copies follow in new-name order.

    In every tag role and table layout, and in every mapping order: the table, the
    keys and every row (sync and async) list the origin's columns as the origin does,
    then ``x3``, ``y2``, ``z1``.
    """
    content_hashes, pipeline_hashes = set(), set()
    for tag_order in (MAIN.tags, MAIN.tags[::-1]):
        origin = make_source(MAIN, Arrangement(tag_order, layout, roles))
        origin_table = origin.as_table()
        origin_tags, origin_data = origin.keys()
        for order in itertools.permutations(_COPIES):
            source = DerivedSource(
                origin, tags_as_data=dict(order), source_id="with_tags_as_data"
            )
            content_hashes.add(source.content_hash())
            pipeline_hashes.add(source.pipeline_hash())
            table = source.as_table()
            assert table.column_names == [*origin_table.column_names, "x3", "y2", "z1"]
            for tag, target in _COPIES:
                assert table[target].equals(origin_table[tag])
            assert source.keys() == (origin_tags, (*origin_data, "x3", "y2", "z1"))
            sync_rows = [
                (t.keys(), d.keys(), d.as_dict()) for t, d in source.iter_data()
            ]
            async_rows = [
                (t.keys(), d.keys(), d.as_dict())
                async for t, d in source.async_iter_data()
            ]
            assert sync_rows == async_rows
            for index, (tags, data, values) in enumerate(sync_rows):
                assert tags == origin_tags
                assert data == (*origin_data, "x3", "y2", "z1")
                for tag, target in _COPIES:
                    assert values[target] == origin_table[tag][index].as_py()
    assert len(content_hashes) == len(pipeline_hashes) == 1


def test_the_review_layout_keeps_its_order() -> None:
    """The review's interleaved row literal keeps ``a, k, b, l`` before the copies."""
    origin = DictSource(
        data=[{"a": 10, "k": 1, "b": 20, "l": 2}],
        tag_columns=["k", "l"],
        tag_only_columns=True,
        record_id_columns=["k", "l"],
        source_id="inputs",
    )
    source = DerivedSource(
        origin,
        tags_as_data={"l": "l_copy", "k": "k_copy"},
        source_id="keyed",
        record_id_columns=["k", "l"],
    )
    assert source.as_table().column_names == ["a", "k", "b", "l", "k_copy", "l_copy"]


@pytest.mark.parametrize("roles", ROLES)
def test_a_fresh_and_an_existing_keyed_cache_share_the_direct_layout(
    roles: str, tmp_path: Path
) -> None:
    """A keyed cache, fresh or reopened, presents the direct read's columns."""
    origin = make_source(MAIN, Arrangement(MAIN.tags, INTERLEAVED, roles))

    def derived() -> DerivedSource:
        return DerivedSource(
            origin,
            tags_as_data={"t3": "x3", "t1": "z1"},
            source_id="keyed",
            record_id_columns=MAIN.tags,
        )

    direct = derived().as_table().column_names
    assert direct == [*origin.as_table().column_names, "x3", "z1"]
    cache_db = DeltaTableDatabase(tmp_path / "cache")
    fresh = derived().cached(cache_db).as_table()
    existing = derived().cached(cache_db).as_table()
    assert fresh.column_names == direct
    assert existing.column_names == direct
    assert existing.num_rows == fresh.num_rows == 6


# ── 3. a function tie of recording time and result id ───────────────────────


def test_a_function_tie_of_time_and_result_id_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One result id stored for two versions of a lineage at one instant is refused.

    Two jobs of one name share a database and read one keyed row whose plain tag
    ``state`` changes between them. The input data is the same, so the second run
    reuses the first result (one result id); a fixed clock gives both pipeline rows
    one recording time. Neither is the most recent: the read raises, naming the
    lineage and both candidates.
    """
    instant = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)

    class FixedClock(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> FixedClock:  # pyright: ignore[reportIncompatibleMethodOverride]  # a fixed clock for the test
            return cls.fromtimestamp(instant.timestamp(), tz)

    monkeypatch.setattr(function_node, "datetime", FixedClock)
    database = InMemoryArrowDatabase()

    def run(state: str):
        source = DictSource(
            data=[{"id": 1, "state": state, "x": 10, "y": 5}],
            tag_columns=["id", "state"],
            tag_only_columns=True,
            record_id_columns="id",
            source_id="inputs",
        )
        job = PipelineJob(name="phase", database=database)
        with job:
            FunctionPod.from_fn(double, output_keys="result")(source, label="double")
        job.run()
        return job.nodes["double"]

    run("before")
    node = run("after")
    records = node.get_all_records(all_info=True)
    assert records is not None and records.num_rows == 2
    assert len(set(records["__data_id"].to_pylist())) == 1
    assert len(set(records["__recorded_at"].to_pylist())) == 1

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        derived = node.stored_source()
    with pytest.raises(RowIdentifierError) as raised:
        derived.head(1)
    message = str(raised.value)
    assert "tie for the most recent" in message
    assert "derived_row_v1:" in message
    assert "stored row 0" in message and "stored row 1" in message
    assert "before" not in message and "after" not in message
    assert '{"id":1}' not in message
    assert message.count("2026-01-02T03:04:05+00:00") == 2
    assert "One result id was stored for two versions" in message
