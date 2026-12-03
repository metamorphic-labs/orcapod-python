"""A saved cache across a derived source's record-id policy change (ITL-1564).

A saved ``CachedSource`` config holds its resolved cache path. A path that followed
the source's content hash (automatic) follows the rebuilt source's content hash again
on load, so a derived source rebuilt with the lineage fold opens its own cache, never
the positional cache an earlier version wrote. A path given explicitly is kept, and a
cache there holding rows of another record-id policy is refused before anything is
read or written. A source that cannot be rebuilt (a proxy) still reads the saved path.

The earlier version is reproduced exactly: its automatic path (the content hash it gave
the derivation below, pinned) and its rows (positional ``row_0``), and its saved config
(the same keys without ``cache_path_given``).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import File, PipelineJob
from orcapod.core.sources import CachedSource, CSVSource, DerivedSource, DictSource
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.core.streams.view import ViewStatus
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import CachedSourceIdMismatchError, InputValidationError
from orcapod.operators import MapData

from ..operators.several_items import LAYOUTS, MAIN, ROLES, Arrangement, make_source

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")

COPIES = {"k": "k_copy", "l": "l_copy"}

# The content hash the revision before ITL-1564 gave ``_derived`` (default record
# ids, then positional), and so the automatic cache path it wrote its rows to.
_PRE_FOLD_CONTENT_HEX = (
    "6a44c5207ef69d35c6ffd861e0bc8fbb2ac3b0930d8723f94ae1562b83d55713"
)
OLD_PATH = ("source", f"node:{_PRE_FOLD_CONTENT_HEX}")


def _csv(root: Path) -> CSVSource:
    path = root / "inputs.csv"
    if not path.exists():
        _ = path.write_text("a,k,b,l\n10,1,20,2\n")
    return CSVSource(
        str(path),
        tag_columns=["k", "l"],
        tag_only_columns=True,
        record_id_columns=["k", "l"],
        source_id="inputs",
    )


def _derived(root: Path, **kwargs: Any) -> DerivedSource:
    return DerivedSource(_csv(root), source_id="stored", tags_as_data=COPIES, **kwargs)


def _record_ids(table: pa.Table | None) -> list[str]:
    assert table is not None
    (column,) = [c for c in table.column_names if c.startswith("_tag_record_id::")]
    return [str(value) for value in table[column].to_pylist()]


def _read(source: CachedSource) -> list[str]:
    return _record_ids(source.as_table(columns={"system_tags": True}))


def _stored(cache_db: Path, path: tuple[str, ...]) -> list[str]:
    return _record_ids(
        DeltaTableDatabase(cache_db).get_all_records(
            (*path, "sdb_v2"), record_id_column="_record_hash"
        )
    )


def _write_pre_fold_cache(root: Path, path: tuple[str, ...]) -> None:
    """The rows the earlier version cached for ``_derived``: positional ids."""
    positional = _derived(root, record_id_columns=())
    database = DeltaTableDatabase(root / "cache")
    if path != OLD_PATH:
        assert _read(CachedSource(positional, database, cache_path=path)) == ["row_0"]
        return

    scratch = InMemoryArrowDatabase()
    seed = positional.cached(scratch)
    assert _read(seed) == ["row_0"]
    stored = scratch.get_all_records(seed.cache_path, record_id_column="_record_hash")
    assert stored is not None
    database.add_records((*path, "sdb_v2"), stored, record_id_column="_record_hash")
    database.flush()


def _pre_fold_config(config: dict[str, Any]) -> dict[str, Any]:
    """The config the earlier version saved: the old path, no ``cache_path_given``."""
    old = {k: v for k, v in config.items() if k != "cache_path_given"}
    old["cache_path"] = list(OLD_PATH)
    old["inner_source"] = {
        **old["inner_source"],
        "content_hash": f"semantic_v1:{_PRE_FOLD_CONTENT_HEX}",
    }
    return old


def test_the_pinned_path_is_the_derivations_automatic_form(tmp_path: Path) -> None:
    folded = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    config = folded.to_config()
    assert config["cache_path_given"] is False
    assert config["cache_path"][0] == "source"
    assert folded.content_hash().to_hex() != _PRE_FOLD_CONTENT_HEX


def test_a_saved_job_from_before_the_fold_opens_its_own_cache(tmp_path: Path) -> None:
    """The earlier version cached and saved the job; this version loads it."""
    _write_pre_fold_cache(tmp_path, OLD_PATH)
    cache = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    job = PipelineJob(name="consumer", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        _ = MapData({"a": "out"})(cache, label="map")
    saved = tmp_path / "job.json"
    job.save(saved)
    document = json.loads(saved.read_text())
    bound = document["bindings"]["sources"]["stored"]
    document["bindings"]["sources"]["stored"] = _pre_fold_config(bound)
    _ = saved.write_text(json.dumps(document))

    loaded = PipelineJob.load(saved, database=DeltaTableDatabase(tmp_path / "db"))
    source = loaded.nodes["stored"].bound_source
    assert isinstance(source, CachedSource)
    assert source.cache_path[:2] != OLD_PATH
    ids = _read(source)
    assert len(ids) == 1 and ids[0].startswith("derived_row_v1:")
    assert _stored(tmp_path / "cache", OLD_PATH) == ["row_0"]


def test_a_cache_config_from_before_the_fold_opens_its_own_cache(
    tmp_path: Path,
) -> None:
    _write_pre_fold_cache(tmp_path, OLD_PATH)
    current = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    reloaded = CachedSource.from_config(_pre_fold_config(current.to_config()))
    assert reloaded.cache_path == current.cache_path
    ids = _read(reloaded)
    assert len(ids) == 1 and ids[0].startswith("derived_row_v1:")
    assert _stored(tmp_path / "cache", OLD_PATH) == ["row_0"]


def test_an_automatic_path_round_trips(tmp_path: Path) -> None:
    cache = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    expected = _read(cache)
    reloaded = CachedSource.from_config(cache.to_config())
    assert reloaded.cache_path == cache.cache_path
    assert _read(reloaded) == expected


def test_a_legacy_automatic_path_migrates_after_a_cache_only_resave(
    tmp_path: Path,
) -> None:
    _write_pre_fold_cache(tmp_path, OLD_PATH)
    current = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    original = _pre_fold_config(current.to_config())
    (tmp_path / "inputs.csv").unlink()
    cache_only = CachedSource.from_config(original)
    assert _read(cache_only) == ["row_0"]
    resaved = cache_only.to_config()

    _ = _csv(tmp_path)
    restored = CachedSource.from_config(resaved)
    assert restored.cache_path == current.cache_path
    (record_id,) = _read(restored)
    assert record_id.startswith("derived_row_v1:")
    assert _stored(tmp_path / "cache", OLD_PATH) == ["row_0"]


def test_fixed_caches_with_swapped_copies_of_equal_content_files_keep_separate_rows(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"
    _ = first.write_bytes(b"same content")
    _ = second.write_bytes(b"same content")
    database = InMemoryArrowDatabase()

    def cache(key: int, copies: dict[str, str]) -> CachedSource:
        origin = DictSource(
            [{"key": key, "first": File(first), "second": File(second), "value": key}],
            tag_columns=["key", "first", "second"],
            tag_only_columns=True,
            record_id_columns=["key"],
            source_id="inputs",
        )
        source = DerivedSource(origin, source_id="stored", tags_as_data=copies)
        return CachedSource(source, database, cache_path=("fixed", "cache"))

    initial = cache(1, {"first": "left", "second": "right"})
    original = initial.as_table()
    assert original["left"].equals(original["first"])
    assert not original["first"].equals(original["second"])

    swapped = cache(2, {"first": "right", "second": "left"})
    assert swapped.head(1).status is ViewStatus.NOT_COMPUTED
    updated = swapped.as_table()
    assert updated["key"].to_pylist() == [2]
    assert updated["left"].equals(updated["second"])
    assert swapped.cache_path != initial.cache_path
    assert initial.as_table().equals(original)
    stored = database.get_all_records(
        initial.cache_path, record_id_column="_record_hash"
    )
    assert stored is not None
    assert stored["key"].to_pylist() == [1]
    assert stored["left"].equals(stored["first"])


def test_cold_fixed_cache_head_does_not_hash_a_deleted_file(tmp_path: Path) -> None:
    path = tmp_path / "input.txt"
    _ = path.write_bytes(b"content")
    database = InMemoryArrowDatabase()

    def cache() -> CachedSource:
        origin = DictSource(
            [{"key": 1, "file": File(path), "value": 5}],
            tag_columns=["key", "file"],
            tag_only_columns=True,
            record_id_columns=["key"],
            source_id="inputs",
        )
        source = DerivedSource(
            origin, source_id="stored", tags_as_data={"file": "copy"}
        )
        return CachedSource(source, database, cache_path=("fixed", "cache"))

    written = cache()
    assert written.as_table().num_rows == 1
    reopened = cache()
    path.unlink()

    view = reopened.head(1)
    assert view.status is ViewStatus.NOT_COMPUTED
    assert view.table.num_rows == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("async_read", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("roles", ROLES)
async def test_fixed_cache_selects_exact_tag_copies_in_either_mapping_order(
    async_read: bool,
    reverse: bool,
    layout: str,
    roles: str,
) -> None:
    database = InMemoryArrowDatabase()
    path = ("fixed", "cache")
    origin = make_source(MAIN, Arrangement(MAIN.tags, layout, roles))
    origin_columns = origin.as_table().column_names
    _, origin_data = origin.keys()
    copies = [("t1", "z1"), ("t2", "y2"), ("t3", "x3")]

    def cache(items: list[tuple[str, str]]) -> CachedSource:
        source = DerivedSource(origin, source_id="stored", tags_as_data=dict(items))
        return CachedSource(source, database, cache_path=path)

    async def read(cache: CachedSource) -> list[tuple[tuple[str, ...], dict[str, Any]]]:
        if async_read:
            return [
                (data.keys(), data.as_dict())
                async for _, data in cache.async_iter_data()
            ]
        return [(data.keys(), data.as_dict()) for _, data in cache.iter_data()]

    for size in (2, 3) if reverse else (3, 2):
        items = copies[:size]
        written = cache(items)
        columns = sorted(target for _, target in items)
        rows = await read(written)
        assert len(rows) == 6
        assert all(keys == (*origin_data, *columns) for keys, _ in rows)
        table = written.as_table()
        assert table.column_names == [*origin_columns, *columns]
        for tag, target in items:
            assert table[target].equals(table[tag])
        reordered = cache(items[::-1])
        assert reordered.cache_path == written.cache_path
        assert await read(reordered) == rows
    assert cache(copies[:2]).cache_path != cache(copies).cache_path


def _proxy(source: DerivedSource, *, save_config: bool) -> SourceProxy:
    tags, data = source.output_schema()
    return SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        tags,
        data,
        source_config=source.to_config() if save_config else None,
    )


def test_an_explicit_cache_rechecks_policy_after_a_proxy_binds(tmp_path: Path) -> None:
    path = ("fixed", "cache")
    _write_pre_fold_cache(tmp_path, path)
    source = _derived(tmp_path)
    proxy = _proxy(source, save_config=True)
    cache = CachedSource(proxy, DeltaTableDatabase(tmp_path / "cache"), cache_path=path)
    assert _read(cache) == ["row_0"]

    proxy.bind(source)
    with pytest.raises(CachedSourceIdMismatchError, match="record-id policy"):
        _ = _read(cache)
    assert _stored(tmp_path / "cache", cache.cache_path[:-1]) == ["row_0"]


def test_a_bound_proxy_without_config_reads_the_tag_copy_history(
    tmp_path: Path,
) -> None:
    path = ("fixed", "cache")
    database = DeltaTableDatabase(tmp_path / "cache")
    written = CachedSource(_derived(tmp_path), database, cache_path=path)
    assert written.as_table()["k"].to_pylist() == [1]

    _ = (tmp_path / "inputs.csv").write_text("a,k,b,l\n30,3,40,4\n")
    source = _derived(tmp_path)
    proxy = _proxy(source, save_config=False)
    reopened = CachedSource(proxy, database, cache_path=path)
    proxy.bind(source)
    assert reopened.cache_path == written.cache_path
    table = reopened.as_table()
    assert table.num_rows == 2
    assert set(table["k_copy"].to_pylist()) == {1, 3}


@pytest.mark.parametrize("alteration", ["swapped", "missing"])
def test_cache_only_fixed_paths_use_saved_tag_copies(
    tmp_path: Path,
    alteration: str,
) -> None:
    database = DeltaTableDatabase(tmp_path / "cache")
    cache = CachedSource(_derived(tmp_path), database, cache_path=("fixed", "cache"))
    assert cache.as_table()["k_copy"].to_pylist() == [1]
    config = cache.to_config()
    config["inner_source"]["tags_as_data"] = dict(reversed(COPIES.items()))
    (tmp_path / "inputs.csv").unlink()

    reopened = CachedSource.from_config(config)
    assert isinstance(reopened.cached_source, SourceProxy)
    assert reopened.cache_path == cache.cache_path
    assert reopened.as_table()["k_copy"].to_pylist() == [1]

    if alteration == "swapped":
        config["inner_source"]["tags_as_data"] = {"k": "l_copy", "l": "k_copy"}
    else:
        del config["inner_source"]["tags_as_data"]
    changed = CachedSource.from_config(config)
    assert isinstance(changed.cached_source, SourceProxy)
    assert changed.get_all_records() is None
    assert changed.as_table().num_rows == 0
    assert changed.cache_path != cache.cache_path


@pytest.mark.parametrize("through_config", [False, True])
def test_an_explicit_path_holding_another_policys_rows_is_refused(
    tmp_path: Path, through_config: bool
) -> None:
    explicit = ("explicit", "cache")
    _write_pre_fold_cache(tmp_path, explicit)
    folded = CachedSource(
        _derived(tmp_path),
        cache_database=DeltaTableDatabase(tmp_path / "cache"),
        cache_path=explicit,
    )
    if through_config:
        config = folded.to_config()
        assert config["cache_path_given"] is True
        path = folded.cache_path
        folded = CachedSource.from_config(config)
        assert folded.cache_path == path
    with pytest.raises(CachedSourceIdMismatchError, match="record-id policy") as caught:
        _ = folded.as_table()
    assert "row_0" in str(caught.value)
    assert "new cache_path" in str(caught.value)
    with pytest.raises(CachedSourceIdMismatchError):
        _ = folded.check_for_new_data()
    assert _stored(tmp_path / "cache", folded.cache_path[:-1]) == ["row_0"]


@pytest.mark.parametrize(
    ("writer", "record_id_columns", "foreign"),
    [
        (None, (), "derived_row_v1:"),
        ((), None, "row_0"),
        ((), ["k", "l"], "row_0"),
        (["k", "l"], None, '{"k":1,"l":2}'),
        (["k", "l"], ["l", "k"], '{"k":1,"l":2}'),
    ],
    ids=[
        "fold-then-position",
        "position-then-fold",
        "position-then-keys",
        "keys-then-fold",
        "key-order-changed",
    ],
)
def test_each_policy_refuses_the_others_rows(
    tmp_path: Path, writer: Any, record_id_columns: Any, foreign: str
) -> None:
    """Every record-id policy reads only its own rows at one explicit path."""
    explicit = ("explicit", "cache")
    _ = CachedSource(
        _derived(tmp_path, record_id_columns=writer),
        cache_database=DeltaTableDatabase(tmp_path / "cache"),
        cache_path=explicit,
    ).as_table()
    reader = CachedSource(
        _derived(tmp_path, record_id_columns=record_id_columns),
        cache_database=DeltaTableDatabase(tmp_path / "cache"),
        cache_path=explicit,
    )
    with pytest.raises(CachedSourceIdMismatchError) as caught:
        _ = reader.as_table()
    assert foreign in str(caught.value)


@pytest.mark.parametrize(
    ("record_id_columns", "expected"),
    [
        (["k", "k"], '{"k":1}'),
        (["l", "k", "l"], '{"l":2,"k":1}'),
    ],
    ids=["one-key-repeated", "two-keys-one-repeated"],
)
def test_repeated_key_columns_read_their_own_rows_at_an_explicit_path(
    tmp_path: Path, record_id_columns: list[str], expected: str
) -> None:
    """A repeated key column is written once in the id, and the policy check agrees."""
    explicit = ("explicit", "cache")

    def cache() -> CachedSource:
        return CachedSource(
            _derived(tmp_path, record_id_columns=record_id_columns),
            cache_database=DeltaTableDatabase(tmp_path / "cache"),
            cache_path=explicit,
        )

    assert _read(cache()) == [expected]
    assert _read(cache()) == [expected]
    reloaded = CachedSource.from_config(cache().to_config())
    assert _read(reloaded) == [expected]
    assert _stored(tmp_path / "cache", reloaded.cache_path[:-1]) == [expected]


def test_an_explicit_path_of_the_same_policy_reads_its_rows(tmp_path: Path) -> None:
    explicit = ("explicit", "cache")

    def cache() -> CachedSource:
        return CachedSource(
            _derived(tmp_path),
            cache_database=DeltaTableDatabase(tmp_path / "cache"),
            cache_path=explicit,
        )

    written = cache()
    first = _read(written)
    assert _read(cache()) == first
    assert _stored(tmp_path / "cache", written.cache_path[:-1]) == first


@pytest.mark.parametrize("pre_fold", [False, True])
def test_a_cache_only_reconstruction_reads_the_saved_path(
    tmp_path: Path, pre_fold: bool
) -> None:
    """With the origin gone, a proxy stands in and the saved path is read as saved."""
    if pre_fold:
        _write_pre_fold_cache(tmp_path, OLD_PATH)
    cache = _derived(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    config = _pre_fold_config(cache.to_config()) if pre_fold else cache.to_config()
    expected = ["row_0"] if pre_fold else _read(cache)
    (tmp_path / "inputs.csv").unlink()
    reloaded = CachedSource.from_config(config)
    assert isinstance(reloaded.cached_source, SourceProxy)
    assert reloaded.cache_path == (*config["cache_path"], "sdb_v2")
    assert ("cache_path_given" not in reloaded.to_config()) is pre_fold
    assert _read(reloaded) == expected


@pytest.mark.parametrize("flag", [None, False, True])
def test_an_ordinary_source_keeps_its_path(tmp_path: Path, flag: bool | None) -> None:
    """A source with no policy change reads the path it was saved with."""
    cache = _csv(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    expected = _read(cache)
    config = cache.to_config()
    if flag is None:
        del config["cache_path_given"]
    else:
        config["cache_path_given"] = flag
    reloaded = CachedSource.from_config(config)
    assert reloaded.cache_path == cache.cache_path
    assert _read(reloaded) == expected


def test_a_legacy_explicit_path_with_a_different_hash_stays_fixed(
    tmp_path: Path,
) -> None:
    explicit = ("source", "node:" + "1" * 64)
    original = CachedSource(
        _csv(tmp_path),
        cache_database=DeltaTableDatabase(tmp_path / "cache"),
        cache_path=explicit,
    )
    expected = _read(original)
    config = original.to_config()
    del config["cache_path_given"]
    reloaded = CachedSource.from_config(config)
    assert reloaded.cache_path == original.cache_path
    assert reloaded.to_config()["cache_path_given"] is True
    assert _read(reloaded) == expected


@pytest.mark.parametrize("flag", [None, False])
def test_an_ordinary_source_whose_schema_drifted_is_refused_at_its_saved_path(
    tmp_path: Path, flag: bool | None
) -> None:
    """An ordinary source never moves to a new cache table on reload.

    Its inferred schema drifts (a column now holds text), its source id stays: the
    saved automatic path is read, and its cache is refused before anything is added.
    """
    cache = _csv(tmp_path).cached(DeltaTableDatabase(tmp_path / "cache"))
    expected = _read(cache)
    config = cache.to_config()
    if flag is None:
        del config["cache_path_given"]
    else:
        assert config["cache_path_given"] is flag
    saved_path = cache.cache_path
    _ = (tmp_path / "inputs.csv").write_text("a,k,b,l\ntext,1,20,2\n")

    reloaded = CachedSource.from_config(config)
    assert reloaded.cache_path == saved_path
    with pytest.raises(InputValidationError):
        _ = reloaded.as_table()
    assert _stored(tmp_path / "cache", saved_path[:-1]) == expected
