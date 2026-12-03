"""File sources save the filesystem spelling and pin their open inputs."""

from __future__ import annotations

import csv
import gzip
import sqlite3
from collections.abc import Callable
from contextlib import closing
from functools import partial
from os import PathLike
from pathlib import Path
from typing import Literal, cast, final

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import CSVSource, DeltaTableSource, SQLiteTableSource
from orcapod.types import ContentHash

FileSource = CSVSource | DeltaTableSource | SQLiteTableSource
SourceFactory = Callable[[str | PathLike[str]], FileSource]
SourceKind = Literal["csv", "delta", "sqlite"]


def write_readings(
    kind: SourceKind, path: Path, readings: list[int], *, alternate_layout: bool
) -> None:
    """Write two rows with two tags and two data columns in the requested layout."""
    columns: dict[str, list[str] | list[int]] = {
        "station": ["a", "b"],
        "trial": [1, 2],
        "reading": readings,
        "offset": [2, 3],
    }
    if alternate_layout:
        columns = {
            name: columns[name] for name in ("offset", "trial", "reading", "station")
        }
    if kind == "csv":
        with path.open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(columns)
            writer.writerows(zip(*columns.values(), strict=True))
    elif kind == "delta":
        write_deltalake(
            path, pa.table({name: pa.array(values) for name, values in columns.items()})
        )
    else:
        if alternate_layout:
            definition = "offset INTEGER NOT NULL, trial INTEGER PRIMARY KEY, reading INTEGER NOT NULL, station TEXT"
        else:
            definition = "station TEXT, trial INTEGER PRIMARY KEY, reading INTEGER NOT NULL, offset INTEGER NOT NULL"
        with closing(sqlite3.connect(path)) as conn, conn:
            _ = conn.execute(f"CREATE TABLE readings ({definition})")
            _ = conn.executemany(
                "INSERT INTO readings VALUES (?, ?, ?, ?)",
                zip(*columns.values(), strict=True),
            )


@pytest.fixture(params=[False, True], ids=["standard-layout", "alternate-layout"])
def alternate_layout(request: pytest.FixtureRequest) -> bool:
    """Exercise both tag orders and both physical column layouts."""
    return cast(bool, request.param)


@pytest.fixture(params=["csv", "delta", "sqlite"])
def file_source(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    alternate_layout: bool,
) -> tuple[SourceFactory, Path, str]:
    """Create fixtures with the same file name and different data in two directories."""
    kind = cast(SourceKind, request.param)
    tags = ["trial", "station"] if alternate_layout else ["station", "trial"]
    if kind == "csv":
        path = Path("readings.csv")
        build: SourceFactory = partial(
            CSVSource, tag_columns=tags, tag_only_columns=True
        )
        config_key = "file_path"
    elif kind == "delta":
        path = Path("readings")
        build = partial(DeltaTableSource, tag_columns=tags, tag_only_columns=True)
        config_key = "delta_table_path"
    else:
        path = Path("readings.sqlite")
        build = partial(
            SQLiteTableSource,
            table_name="readings",
            tag_columns=tags,
            tag_only_columns=True,
        )
        config_key = "db_path"

    for directory, readings in (("original", [12, 15]), ("other", [50, 15])):
        folder = tmp_path / directory
        folder.mkdir()
        write_readings(kind, folder / path, readings, alternate_layout=alternate_layout)
    monkeypatch.chdir(tmp_path / "original")
    return build, path, config_key


@pytest.fixture(params=[False, True], ids=["relative", "absolute"])
def path_text(
    request: pytest.FixtureRequest, file_source: tuple[SourceFactory, Path, str]
) -> str:
    """Supply the same path as either relative or absolute text."""
    _, path, _ = file_source
    return str(path.resolve() if cast(bool, request.param) else path)


def assert_path_contract(source: FileSource, config_key: str, text: str) -> None:
    """Check that the default name and saved path preserve the supplied text."""
    expected_name = f"{text}:main.readings" if config_key == "db_path" else text
    assert source.source_name == expected_name
    assert source.to_config()[config_key] == text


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
    """Use the filesystem spelling for identity and apply the string config rules."""
    build, path, config_key = file_source
    path_like = TextPath(f"./{path}")
    source = build(path_like)
    from_string = build(path_like.text)
    assert_path_contract(from_string, config_key, path_like.text)
    assert source.source_id == from_string.source_id
    assert source.to_config() == from_string.to_config()
    assert source.as_table().equals(from_string.as_table())
    assert path_like.calls == 1


@function_pod(output_keys="adjusted")
def adjust(reading: int | None, offset: int | None) -> int | None:
    """Adjust a reading by its offset."""
    if reading is None or offset is None:
        return None
    return reading + offset


def sorted_values(table: pa.Table, column: str) -> list[int]:
    """Read the fixture's non-null integer values in sorted order."""
    return sorted(cast(list[int], table[column].to_pylist()))


def test_delta_source_preserves_table_uri(
    tmp_path: Path, alternate_layout: bool
) -> None:
    """A Delta table URI can be opened, saved, and restored verbatim."""
    path = tmp_path / "table with spaces"
    write_readings("delta", path, [12, 15], alternate_layout=alternate_layout)
    uri = path.as_uri()
    tags = ["trial", "station"] if alternate_layout else ["station", "trial"]
    from_string = DeltaTableSource(uri, tag_columns=tags, tag_only_columns=True)
    from_path = DeltaTableSource(TextPath(uri), tag_columns=tags, tag_only_columns=True)

    assert_path_contract(from_string, "delta_table_path", uri)
    assert from_path.to_config() == from_string.to_config()
    restored = DeltaTableSource.from_config(from_path.to_config())
    assert restored.source_id == from_string.source_id
    assert sorted_values(restored.as_table(), "reading") == [12, 15]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_completed_job_round_trips_a_path_source(
    file_source: tuple[SourceFactory, Path, str],
    path_text: str,
    tmp_path: Path,
    asynchronous: bool,
) -> None:
    """Save completed jobs and replay both input forms from persisted results."""
    build, _, config_key = file_source
    from_string = build(path_text)
    from_path = build(Path(path_text))
    assert_path_contract(from_string, config_key, path_text)
    assert from_path.source_id == from_string.source_id
    assert from_path.to_config() == from_string.to_config()
    assert from_path.content_hash() == from_string.content_hash()
    assert from_path.as_table().equals(from_string.as_table())

    pipeline_hashes: list[ContentHash] = []
    for source, filename in ((from_string, "string.json"), (from_path, "path.json")):
        database = InMemoryArrowDatabase()
        with PipelineJob(name="readings", database=database) as job:
            _ = adjust.pod(source)
        summary = await job.run_async() if asynchronous else job.run()
        assert summary.ok
        output = cast(FunctionJobNode, job.nodes["adjust"])
        assert sorted_values(output.as_table(), "adjusted") == [14, 18]
        pipeline_hashes.append(output.pipeline_hash())
        saved = tmp_path / filename
        job.save(saved)

        loaded = PipelineJob.load(saved, database=database)
        summary = (
            await loaded.run_async(load_only=True)
            if asynchronous
            else loaded.run(load_only=True)
        )
        assert summary.ok
        restored = loaded.sources[source.source_name]
        assert restored.content_hash() == source.content_hash()
        assert restored.as_table().equals(source.as_table())
        replayed = cast(FunctionJobNode, loaded.nodes["adjust"])
        assert replayed.pipeline_hash() == output.pipeline_hash()
        assert replayed.content_hash() == output.content_hash()
        assert sorted_values(replayed.as_table(), "adjusted") == [14, 18]
    assert pipeline_hashes[0] == pipeline_hashes[1]


def test_refresh_and_job_load_after_working_directory_change(
    file_source: tuple[SourceFactory, Path, str],
    path_text: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refresh the original source and load using the saved path from the new directory."""
    build, _, config_key = file_source
    from_string = build(path_text)
    from_path = build(Path(path_text))
    assert_path_contract(from_string, config_key, path_text)
    expected_rows = [12, 15] if Path(path_text).is_absolute() else [15, 50]

    saved_jobs: list[tuple[FileSource, Path, InMemoryArrowDatabase]] = []
    for source, filename in ((from_string, "string.json"), (from_path, "path.json")):
        database = InMemoryArrowDatabase()
        with PipelineJob(name="readings", database=database) as job:
            _ = adjust.pod(source)
        saved = tmp_path / filename
        job.save(saved)
        saved_jobs.append((source, saved, database))

    monkeypatch.chdir(tmp_path / "other")
    for source, saved, database in saved_jobs:
        assert source.check_for_new_data() is False
        assert sorted_values(source.as_table(), "reading") == [12, 15]
        loaded = PipelineJob.load(saved, database=database)
        restored = loaded.sources[source.source_name]
        assert sorted_values(restored.as_table(), "reading") == expected_rows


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
        _ = build(cast(PathLike[str], path))


def test_source_follows_a_symlink_before_a_parent_segment(
    file_source: tuple[SourceFactory, Path, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read the file the path names, and keep that file after a directory change.

    ``alias`` links to a folder inside ``other``, so ``alias/..`` is ``other``, not
    the working directory: removing ``..`` before following the link would read the
    working directory's file.
    """
    build, path, config_key = file_source
    (tmp_path / "other" / "target").mkdir()
    Path("alias").symlink_to(tmp_path / "other" / "target", target_is_directory=True)
    text = f"alias/../{path}"

    source = build(text)
    assert_path_contract(source, config_key, text)
    assert sorted_values(source.as_table(), "reading") == [15, 50]

    monkeypatch.chdir(tmp_path)
    assert source.check_for_new_data() is False
    assert sorted_values(source.as_table(), "reading") == [15, 50]


def csv_readings_bytes(
    folder: Path, readings: list[int], *, alternate_layout: bool
) -> bytes:
    """Return the CSV text ``write_readings`` writes, as bytes."""
    path = folder / "readings-bytes.csv"
    write_readings("csv", path, readings, alternate_layout=alternate_layout)
    data = path.read_bytes()
    path.unlink()
    return data


@pytest.mark.parametrize("declared", [False, True], ids=["inferred", "declared"])
@pytest.mark.parametrize(
    ("link_name", "target_name", "compressed"),
    [
        ("readings.csv.gz", "payload", True),
        ("readings.csv", "payload.csv.gz", False),
    ],
    ids=["gz-link-to-plain-name", "plain-link-to-gz-name"],
)
def test_csv_compression_follows_the_supplied_name(
    link_name: str,
    target_name: str,
    compressed: bool,
    declared: bool,
    alternate_layout: bool,
    tmp_path: Path,
) -> None:
    """A link's own name, not its target's, says how the CSV file is compressed.

    The file is read at the link's resolved target, on construction and on a check,
    but decompressed as the supplied name says, as before links were resolved.
    """
    target = tmp_path / target_name

    def write(readings: list[int]) -> None:
        data = csv_readings_bytes(tmp_path, readings, alternate_layout=alternate_layout)
        _ = target.write_bytes(gzip.compress(data) if compressed else data)

    write([12, 15])
    link = tmp_path / link_name
    link.symlink_to(target)
    types = {
        "station": pa.large_string(),
        "trial": pa.int64(),
        "reading": pa.int64(),
        "offset": pa.int64(),
    }
    order = (
        ("offset", "trial", "reading", "station")
        if alternate_layout
        else ("station", "trial", "reading", "offset")
    )
    schema = pa.schema([(name, types[name]) for name in order]) if declared else None

    source = CSVSource(
        str(link),
        tag_columns=["trial", "station"] if alternate_layout else ["station", "trial"],
        schema=schema,
        tag_only_columns=True,
    )
    assert_path_contract(source, "file_path", str(link))
    assert sorted_values(source.as_table(), "reading") == [12, 15]

    write([90, 15])
    assert source.check_for_new_data() is True
    assert sorted_values(source.as_table(), "reading") == [15, 90]


@pytest.mark.parametrize(
    "uri",
    ["file:///data/readings", "s3://bucket/readings"],
    ids=["file-uri", "s3-uri"],
)
@pytest.mark.parametrize("kind", ["csv", "sqlite"])
def test_local_file_source_refuses_a_uri(kind: str, uri: str) -> None:
    """CSV and SQLite read local paths: a URI is refused at construction."""
    with pytest.raises(ValueError, match="local file-system path"):
        if kind == "csv":
            _ = CSVSource(uri, tag_columns=["station"], tag_only_columns=True)
        else:
            _ = SQLiteTableSource(uri, "readings", tag_columns=["station"])


def test_sqlite_source_refuses_a_sqlite_uri(tmp_path: Path) -> None:
    """SQLite's own ``file:`` form is a URI, refused before the database is opened."""
    write_readings(
        "sqlite", tmp_path / "readings.sqlite", [12, 15], alternate_layout=False
    )
    with pytest.raises(ValueError, match="SQLite URI"):
        _ = SQLiteTableSource(
            f"file:{tmp_path / 'readings.sqlite'}?mode=ro",
            "readings",
            tag_columns=["station"],
        )
