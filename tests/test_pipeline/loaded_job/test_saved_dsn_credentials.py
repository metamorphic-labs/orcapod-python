"""A saved job never connects with a PostgreSQL credential setting it holds (ITL-2143).

Every load mode (a full file load, a read-only view, and a full or read-only load from
a pipeline repository) refuses a saved connection string with a reader-owned libpq
parameter, before anything connects, and a save never writes one. Values are obviously
fake placeholders: no test names a real credential file.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

psycopg = pytest.importorskip("psycopg")

from orcapod import PipelineJob, PipelineRepository  # noqa: E402
from orcapod.databases import (  # noqa: E402
    ConnectorArrowDatabase,
    InMemoryArrowDatabase,
    PostgreSQLConnector,
)
from orcapod.sources import CachedSource, PostgreSQLTableSource  # noqa: E402

CLEAN_DSN = "host=localhost port=5432 dbname=mydb user=user"
PARAMETERS = (
    "password",
    "sslpassword",
    "scram_client_key",
    "passfile",
    "service",
    "sslcert",
    "sslkey",
    "sslcertmode",
    "krbsrvname",
    "gsslib",
    "gssdelegation",
    "oauth_issuer",
    "oauth_client_id",
    "sslkeylogfile",
)


def _placeholder(parameter: str) -> str:
    return f"PLACEHOLDER-{parameter.upper()}-VALUE"


def _with(parameter: str) -> str:
    return f"{CLEAN_DSN} {parameter}={_placeholder(parameter)}"


def _known(parameter: str) -> bool:
    return any(
        option.keyword.decode() == parameter
        for option in psycopg.pq.Conninfo.get_defaults()
    )


@pytest.fixture
def postgres() -> Iterator[MagicMock]:
    """Serialize and rebuild PostgreSQL sources and connectors without a server."""
    batches = pa.table(
        {"t1": [1, 2], "t2": ["x", "y"], "x": [3, 4], "y": [5, 6]}
    ).to_batches()
    with (
        patch("psycopg.connect") as connect,
        patch.object(PostgreSQLConnector, "get_table_names", return_value=["records"]),
        patch.object(PostgreSQLConnector, "get_pk_columns", return_value=["t1", "t2"]),
        patch.object(PostgreSQLConnector, "get_column_info", return_value=[]),
        patch.object(
            PostgreSQLConnector, "iter_batches", side_effect=lambda _: iter(batches)
        ),
        patch.object(
            PostgreSQLConnector,
            "current_location",
            return_value=("localhost", 5432, "mydb", "public"),
        ),
    ):
        connect.return_value = MagicMock()
        yield connect


def _source(dsn: str = CLEAN_DSN) -> PostgreSQLTableSource:
    return PostgreSQLTableSource(
        dsn, "records", tag_only_columns=True, source_id="input"
    )


def _job(source: Any, database: Any = None) -> PipelineJob:
    job = PipelineJob("daily", database=database or InMemoryArrowDatabase())
    with job:
        _ = source.select_data_columns(["x", "y"], label="selected")
    return job


def _never_connected_with(connect: MagicMock, parameter: str) -> None:
    for call in connect.call_args_list:
        assert _placeholder(parameter) not in json.dumps([str(a) for a in call.args])


def _edit_source_dsn(document: dict[str, Any], dsn: str, *, cached: bool) -> None:
    config = cast("dict[str, Any]", document["bindings"]["sources"]["input"])
    if cached:
        config = config["inner_source"]
    config["dsn"] = dsn


# ── Save ─────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("parameter", PARAMETERS)
def test_job_save_omits_reader_owned_parameter(
    tmp_path: Path, postgres: MagicMock, parameter: str
) -> None:
    if not _known(parameter):
        pytest.skip(f"the installed libpq does not accept {parameter!r}")
    dsn = _with(parameter)
    path = tmp_path / "job.json"
    source = _source(dsn)
    database = ConnectorArrowDatabase(PostgreSQLConnector(dsn))
    _job(CachedSource(source, cache_database=database), database).save(path)
    raw = path.read_text()
    assert _placeholder(parameter) not in raw
    assert f"{parameter}=" not in raw


# ── Load: a source's connection string ───────────────────────────────────────


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
@pytest.mark.parametrize("parameter", PARAMETERS)
def test_full_file_load_refuses_reader_owned_source_parameter(
    tmp_path: Path,
    postgres: MagicMock,
    caplog: pytest.LogCaptureFixture,
    parameter: str,
    cached: bool,
) -> None:
    path = tmp_path / "job.json"
    source = _source()
    _job(
        CachedSource(source, cache_database=InMemoryArrowDatabase())
        if cached
        else source
    ).save(path)
    document = json.loads(path.read_text())
    _edit_source_dsn(document, _with(parameter), cached=cached)
    _ = path.write_text(json.dumps(document))
    postgres.reset_mock()

    with caplog.at_level(logging.WARNING):
        loaded = PipelineJob.load(path)
    assert "input" not in loaded.sources
    _never_connected_with(postgres, parameter)
    assert _placeholder(parameter) not in caplog.text


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
@pytest.mark.parametrize("parameter", PARAMETERS)
def test_read_only_view_refuses_reader_owned_source_parameter(
    tmp_path: Path, postgres: MagicMock, parameter: str, cached: bool
) -> None:
    path = tmp_path / "job.json"
    source = _source()
    _job(
        CachedSource(source, cache_database=InMemoryArrowDatabase())
        if cached
        else source
    ).save(path)
    document = json.loads(path.read_text())
    _edit_source_dsn(document, _with(parameter), cached=cached)
    _ = path.write_text(json.dumps(document))
    postgres.reset_mock()

    view = PipelineJob.load(path, read_only=True)
    reason = view.unavailable["input"]
    _never_connected_with(postgres, parameter)
    assert _placeholder(parameter) not in reason
    if _known(parameter):
        assert f"'{parameter}'" in reason
    else:
        assert "cannot be checked" in reason


@pytest.mark.parametrize("read_only", [False, True])
@pytest.mark.parametrize("parameter", ["passfile", "service", "sslkey", "password"])
def test_repository_load_refuses_reader_owned_source_parameter(
    postgres: MagicMock, parameter: str, read_only: bool
) -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = _job(_source(), database)
    document = json.loads(job._saved_text())
    _edit_source_dsn(document, _with(parameter), cached=False)
    with patch.object(PipelineJob, "_saved_text", return_value=json.dumps(document)):
        entry = repository.publish(job)
    postgres.reset_mock()

    if read_only:
        view = repository.load(entry.name, database=database, read_only=True)
        assert f"'{parameter}'" in view.unavailable["input"]
    else:
        loaded = repository.load(entry.name, database=database)
        assert "input" not in loaded.sources
    _never_connected_with(postgres, parameter)


@pytest.mark.parametrize("from_repository", [False, True], ids=["file", "repository"])
@pytest.mark.parametrize("parameter", ["passfile", "service", "sslkey", "password"])
def test_template_import_refuses_reader_owned_source_parameter(
    tmp_path: Path,
    postgres: MagicMock,
    caplog: pytest.LogCaptureFixture,
    parameter: str,
    from_repository: bool,
) -> None:
    """Adding a saved job as a template (ITL-2074) applies the same refusal."""
    database = InMemoryArrowDatabase()
    document = json.loads(_job(_source(), database)._saved_text())
    _edit_source_dsn(document, _with(parameter), cached=False)
    target = PipelineJob("recipient", database=InMemoryArrowDatabase())
    postgres.reset_mock()

    with caplog.at_level(logging.WARNING):
        if from_repository:
            repository = PipelineRepository(database)
            with patch.object(
                PipelineJob, "_saved_text", return_value=json.dumps(document)
            ):
                entry = repository.publish(_job(_source(), database))
            postgres.reset_mock()
            _ = target.add_from_template(repository, entry.name)
        else:
            path = tmp_path / "template.json"
            _ = path.write_text(json.dumps(document))
            _ = target.add_from_template(path)
    assert "input" not in target.sources
    _never_connected_with(postgres, parameter)
    assert _placeholder(parameter) not in caplog.text
