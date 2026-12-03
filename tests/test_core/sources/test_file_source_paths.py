"""File sources use the same path text for identity, reads, and saved jobs."""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import cast, final

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import CSVSource, DeltaTableSource, SQLiteTableSource

SourceFactory = Callable[
    [str | os.PathLike[str]], CSVSource | DeltaTableSource | SQLiteTableSource
]


@pytest.fixture(params=["csv", "delta", "sqlite"])
def file_source(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[SourceFactory, Path, str]:
    """Create two rows with two tags and two data columns for each format."""
    monkeypatch.chdir(tmp_path)
    kind = cast(str, request.param)
    tags = ["station", "trial"]
    if kind == "csv":
        path = Path("readings.csv")
        _ = path.write_text("station,trial,reading,offset\na,1,12,2\nb,2,15,3\n")
        return (
            partial(CSVSource, tag_columns=tags, tag_only_columns=True),
            path,
            "file_path",
        )
    if kind == "delta":
        path = Path("readings")
        write_deltalake(
            path,
            pa.table(
                {
                    "station": ["a", "b"],
                    "trial": [1, 2],
                    "reading": [12, 15],
                    "offset": [2, 3],
                }
            ),
        )
        return (
            partial(DeltaTableSource, tag_columns=tags, tag_only_columns=True),
            path,
            "delta_table_path",
        )
    path = Path("readings.sqlite")
    with sqlite3.connect(path) as conn:
        _ = conn.execute("""
            CREATE TABLE readings (
                station TEXT, trial INTEGER PRIMARY KEY,
                reading INTEGER NOT NULL, offset INTEGER NOT NULL
            )
        """)
        _ = conn.executemany(
            "INSERT INTO readings VALUES (?, ?, ?, ?)",
            [("a", 1, 12, 2), ("b", 2, 15, 3)],
        )
    return (
        partial(
            SQLiteTableSource,
            table_name="readings",
            tag_columns=tags,
            tag_only_columns=True,
        ),
        path,
        "db_path",
    )


def test_string_and_path_sources_match(
    file_source: tuple[SourceFactory, Path, str],
) -> None:
    """A relative path's text survives in the config, and both forms read the same."""
    build, path, config_key = file_source
    from_string = build(str(path))
    from_path = build(path)

    assert from_path.source_id == from_string.source_id
    assert from_path.to_config() == from_string.to_config()
    assert from_path.to_config()[config_key] == str(path)
    assert from_path.as_table().equals(from_string.as_table())


@final
class TextPath:
    """A path-like object that tracks calls to its filesystem representation."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.calls = 0

    def __fspath__(self) -> str:
        """Return the original spelling of the path."""
        self.calls += 1
        return self.text


def test_source_converts_path_like_input_once(
    file_source: tuple[SourceFactory, Path, str],
) -> None:
    """Identity and config use the filesystem representation as given."""
    build, path, config_key = file_source
    path_like = TextPath(f"./{path}")
    source = build(path_like)
    assert source.source_id == build(path_like.text).source_id
    assert source.to_config()[config_key] == path_like.text
    assert path_like.calls == 1


@function_pod(output_keys="adjusted")
def adjust(reading: int | None, offset: int | None) -> int | None:
    """Adjust a reading by its offset."""
    if reading is None or offset is None:
        return None
    return reading + offset


def test_job_round_trips_a_path_source(
    file_source: tuple[SourceFactory, Path, str],
) -> None:
    """Loading a saved job rebuilds its file source without rebinding it."""
    build, path, _ = file_source
    source = build(path)
    database = InMemoryArrowDatabase()
    with PipelineJob(name="readings", database=database) as job:
        _ = adjust.pod(source)
    job.save("job.json")

    loaded = PipelineJob.load("job.json", database=database)
    restored = loaded.sources[source.source_name]
    assert restored.content_hash() == source.content_hash()
    assert restored.as_table().equals(source.as_table())


class BytesPath:
    """A path-like object whose filesystem representation is bytes."""

    def __fspath__(self) -> bytes:
        """Return a bytes path."""
        return b"readings"


@pytest.mark.parametrize(
    "path", [b"readings", BytesPath()], ids=["bytes", "bytes-path-like"]
)
def test_source_refuses_bytes_path(
    file_source: tuple[SourceFactory, Path, str], path: bytes | BytesPath
) -> None:
    """Reject bytes from either form before using the path."""
    build, _, _ = file_source
    with pytest.raises(TypeError, match="Source paths must be str or os.PathLike"):
        _ = build(cast(os.PathLike[str], path))
