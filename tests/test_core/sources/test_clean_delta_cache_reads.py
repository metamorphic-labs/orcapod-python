"""Public reads of a clean Delta cache agree with the stacked base."""

from pathlib import Path

import pyarrow as pa
import pytest

from orcapod.core.streams.view import ViewStatus
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import ArrowTableSource
from orcapod.system_constants import constants


def _source(
    custom: dict[str, str] | None = None,
    *,
    new_tag: bool = False,
    data_tag: bool = False,
) -> ArrowTableSource:
    """Make a keyed source with optional custom provenance and a nullable tag."""
    custom = custom or {}
    table = pa.table({"id": [1, 2], "session": [1, 1], "value": [10, 20]})
    for name, value in custom.items():
        table = table.append_column(
            pa.field(name, pa.string(), nullable=False), pa.array([value, value])
        )
    tag_only = ["id", "session"]
    if new_tag:
        table = table.append_column("site", pa.array(["lab", None]))
        tag_only.append("site")
    return ArrowTableSource(
        table,
        source_id="readings",
        tag_columns=[*tag_only, "value"] if data_tag else tag_only,
        tag_only_columns=tag_only,
        record_id_columns=["id", "session"],
        system_tag_columns=tuple(custom),
    )


@pytest.mark.parametrize("read", ["head", "get_all_records"])
@pytest.mark.parametrize(
    "change", ["matching_custom_pair", "added_nullable_tag", "removed_data_tag"]
)
def test_clean_delta_cache_reads_match_the_base(
    tmp_path: Path, change: str, read: str
) -> None:
    database = DeltaTableDatabase(tmp_path)
    path = ("fixed",)
    if change == "matching_custom_pair":
        reader = _source()
        tags, _ = reader.keys(columns={"system_tags": True})
        custom = {
            name.removeprefix(constants.SYSTEM_TAG_PREFIX): (
                reader.source_id
                if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX)
                else "same-custom-id"
            )
            for name in tags
            if name.startswith(constants.SYSTEM_TAG_PREFIX)
        }
        writer = _source(custom)
    else:
        custom = {
            "record_id::legacy": "same-custom-id",
            "source_id::legacy": "arrow_table_v1:readings",
        }
        writer = _source(custom, data_tag=change == "removed_data_tag")
        reader = _source(custom, new_tag=change == "added_nullable_tag")
    seed = writer.cached(database, cache_path=path)
    assert seed.as_table().sort_by("id")["value"].to_pylist() == [10, 20]
    expected = seed.get_all_records()
    assert expected is not None
    reopened = reader.cached(DeltaTableDatabase(tmp_path), cache_path=path)

    if read == "head":
        assert reopened.head().status is ViewStatus.NOT_COMPUTED
    else:
        assert reopened.get_all_records() == expected

    assert seed.get_all_records() == expected


def test_a_short_custom_suffix_cannot_impersonate_the_stored_record_id(
    tmp_path: Path,
) -> None:
    """Keep a clean cache readable when a data-tag becomes data only."""
    custom = {
        "record_id::a": "same-custom-id",
        "source_id::a": "arrow_table_v1:readings",
    }
    # This schema makes the reader's old one-character hash guess match "a".
    table = pa.table(
        {"id": [1, 2], "site": ["lab", "lab"], "value": [10, 20], "count6": [100, 200]}
    )
    for name, value in custom.items():
        table = table.append_column(
            pa.field(name, pa.string(), nullable=False), pa.array([value, value])
        )

    def source(*, data_tag: bool) -> ArrowTableSource:
        return ArrowTableSource(
            table,
            source_id="readings",
            tag_columns=["id", "site", "value"] if data_tag else ["id", "site"],
            tag_only_columns=["id", "site"],
            record_id_columns="id",
            system_tag_columns=tuple(custom),
        )

    path = ("fixed",)
    writer = source(data_tag=True).cached(DeltaTableDatabase(tmp_path), cache_path=path)
    assert writer.as_table().num_rows == 2
    expected = writer.get_all_records()
    assert expected is not None

    reader = source(data_tag=False).cached(
        DeltaTableDatabase(tmp_path), cache_path=path
    )
    assert reader.head().status is ViewStatus.NOT_COMPUTED
    assert reader.get_all_records() == expected
