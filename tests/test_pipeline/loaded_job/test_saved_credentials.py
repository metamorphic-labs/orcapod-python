"""Storage bindings save connection settings without their credentials."""

from __future__ import annotations

import builtins
import json
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pyarrow as pa
import psycopg
import pytest
from deltalake.exceptions import TableNotFoundError
from deltalake.fs import DeltaStorageHandler
from psycopg.conninfo import conninfo_to_dict
from upath import UPath

from orcapod import PipelineJob
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.db_table_source import DBTableSource
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    PostgreSQLConnector,
)
from orcapod.databases.delta_lake_databases import (
    _CREDENTIAL_STORAGE_OPTION_KEYS,
)
from orcapod.databases.storage_utils import parse_base_path
from orcapod.errors import InconsistentSourceError
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import (
    ArrowTableSource,
    CachedSource,
    DerivedSource,
    PostgreSQLTableSource,
)

SECRET = "SYNTHETIC-SECRET-123"
PASSWORD = "synthetic-postgres-password"
SSL_PASSWORD = "synthetic-ssl-password"
CLEAN_DSN = "postgresql://user@localhost:5432/mydb?application_name=app%20name"
PUBLIC_OPTIONS = {
    "AWS_REGION": "us-east-1",
    "aws_DEFAULT_region": "us-east-2",
    "AWS_ENDPOINT_URL": "https://storage.example.test",
    "allow_http": "false",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true",
}
PRIVATE_OPTIONS = {
    "AWS_ACCESS_KEY_ID": "synthetic-access-key",
    "AWS_SECRET_ACCESS_KEY": SECRET,
    "AWS_SESSION_TOKEN": "synthetic-session-token",
    "AZURE_STORAGE_SAS_KEY": "synthetic-sas",
    "GOOGLE_SERVICE_ACCOUNT_KEY": "synthetic-service-account",
}


def _dsn(password: str = PASSWORD) -> str:
    return (
        f"postgresql://user:{password}@localhost:5432/mydb?"
        f"sslpassword={SSL_PASSWORD}&passfile=%2Ftmp%2Ftest.pgpass"
    )


@pytest.fixture
def postgres() -> Iterator[MagicMock]:
    """Exercise actual connector and source serialization without a server."""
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
        yield connect


def _arrow_source(source_id: str = "data") -> ArrowTableSource:
    return ArrowTableSource(
        pa.table({"t1": [1, 2], "t2": ["x", "y"], "x": [3, 4], "y": [5, 6]}),
        source_id=source_id,
        tag_columns=["t1", "t2"],
        tag_only_columns=True,
    )


def _save(
    path: Path, source: RootSource, database: ArrowDatabaseProtocol | None = None
) -> dict[str, Any]:
    with PipelineJob(database=database) as job:
        _ = source.select_data_columns(["x", "y"], label="selected")
    job.save(path)
    raw = path.read_text()
    for secret in (*PRIVATE_OPTIONS.values(), PASSWORD, SSL_PASSWORD):
        assert secret not in raw
    return cast("dict[str, Any]", json.loads(raw)["bindings"])


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("via_upath", [False, True])
def test_delta_job_and_cached_source(
    tmp_path: Path, reverse: bool, via_upath: bool
) -> None:
    if via_upath:
        upath_options = {
            "key": PRIVATE_OPTIONS["AWS_ACCESS_KEY_ID"],
            "secret": SECRET,
            "token": PRIVATE_OPTIONS["AWS_SESSION_TOKEN"],
            "client_kwargs": {"endpoint_url": PUBLIC_OPTIONS["AWS_ENDPOINT_URL"]},
        }
        if reverse:
            upath_options = dict(reversed(upath_options.items()))
        database = DeltaTableDatabase(
            UPath("s3://test-bucket/data", **cast("dict[str, Any]", upath_options))
        )
        public = {"AWS_ENDPOINT_URL": PUBLIC_OPTIONS["AWS_ENDPOINT_URL"]}
    else:
        options = PUBLIC_OPTIONS | PRIVATE_OPTIONS
        if reverse:
            options = dict(reversed(options.items()))
        database = DeltaTableDatabase(tmp_path / "delta", storage_options=options)
        public = PUBLIC_OPTIONS

    path = tmp_path / "job.json"
    bindings = _save(path, _arrow_source(), database)
    assert bindings["database"]["storage_options"] == public

    loaded_database = PipelineJob.load(path).database
    assert isinstance(loaded_database, DeltaTableDatabase)
    assert loaded_database.to_config()["storage_options"] == public
    assert PipelineJob.load(path, database=database).database is database

    bindings = _save(path, CachedSource(_arrow_source(), cache_database=database))
    (cached,) = bindings["sources"].values()
    assert cached["cache_database"]["storage_options"] == public


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("uri", "public", "private_keys"),
    [
        pytest.param(
            "az://fixtures/data",
            {
                "azure_storage_account_name": "fixtureaccount",
                "AZURE_STORAGE_ENDPOINT": "http://127.0.0.1:10000/fixtureaccount",
                "azure_allow_http": "true",
                "account_name": "fixtureaccount",
                "azure_endpoint": "http://127.0.0.1:10000/fixtureaccount",
                "azure_client_id": "fixtureclientid",
                "tenant_id": "fixturetenantid",
                "azure_container_name": "fixtures",
                "azure_identity_endpoint": "http://localhost:10001",
                "azure_use_fabric_endpoint": "false",
                "disable_tagging": "true",
                "azure_connect_timeout": "10s",
            },
            (
                "account_key",
                "azure_storage_access_key",
                "sas_token",
                "bearer_token",
                "azure_client_secret",
                "federated_token_file",
                "azure_fabric_session_token",
            ),
            id="azure",
        ),
        pytest.param(
            "gs://fixtures/data",
            {
                "google_base_url": "http://localhost:4443",
                "base_url": "http://localhost:4443",
                "GOOGLE_ALLOW_HTTP": "true",
                "google_bucket_name": "fixtures",
                "google_skip_signature": "false",
                "google_pool_max_idle_per_host": "3",
                "google_proxy_url": "http://proxy.example.test:8080",
            },
            (
                "google_service_account",
                "service_account_path",
                "google_service_account_path",
                "google_service_account_key",
                "application_credentials",
                "google_bearer_token",
                "certificate_password",
            ),
            id="gcs",
        ),
        pytest.param(
            "s3://fixtures/data",
            {
                "AWS_ENDPOINT_URL_STS": "https://sts.example.test",
                "endpoint_url_sts": "https://sts.example.test",
                "aws_region": "us-east-2",
                "aws_bucket_name": "fixtures",
                "aws_metadata_endpoint": "http://localhost:10002",
                "aws_container_credentials_relative_uri": "/v2/credentials/fixture",
                "aws_role_arn": "arn:aws:iam::123456789012:role/fixture",
                "role_session_name": "fixture-session",
                "aws_web_identity_token_file": "/var/run/fixture/web-identity.jwt",
                "aws_request_payer": "true",
                "aws_virtual_hosted_style_request": "false",
                "aws_skip_signature": "false",
                "aws_sse_kms_key_id": "alias/test-key",
                "aws_connect_timeout": "5s",
            },
            (
                "access_key_id",
                "secret_access_key",
                "aws_token",
                "container_authorization_token_file",
                "aws_sse_customer_key_base64",
            ),
            id="s3",
        ),
    ],
)
def test_delta_cloud_options_reach_backend_after_round_trip(
    tmp_path: Path,
    uri: str,
    public: dict[str, str],
    private_keys: tuple[str, ...],
    reverse: bool,
) -> None:
    path = tmp_path / "job.json"
    private = dict.fromkeys(private_keys, SECRET)
    options = public | private
    if reverse:
        options = dict(reversed(options.items()))
    database = DeltaTableDatabase(uri, storage_options=options)
    with PipelineJob(database=database) as job:
        _ = _arrow_source().select_data_columns(["x", "y"], label="selected")
    job.save(path)

    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)
    raw = path.read_text()
    assert SECRET not in raw
    assert json.loads(raw)["bindings"]["database"]["storage_options"] == public


def test_delta_azure_round_trip_uses_environment_access_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = "az://fixtures/data"
    database = DeltaTableDatabase(
        uri,
        storage_options={
            "azure_storage_account_name": "fixtureaccount",
            "azure_storage_endpoint": "http://127.0.0.1:10000/fixtureaccount",
            "azure_allow_http": "true",
        },
    )
    path = tmp_path / "job.json"
    _ = _save(path, _arrow_source(), database)
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)

    monkeypatch.setenv("AZURE_STORAGE_ACCESS_KEY", "ZmFrZS1rZXk=")

    def open_table(table_uri: str, storage_options: dict[str, str]) -> None:
        # Construct the real storage handler without making a request.
        _ = DeltaStorageHandler(table_uri, options=storage_options)
        raise TableNotFoundError(table_uri)

    with patch("deltalake.DeltaTable", side_effect=open_table) as open_delta:
        assert not loaded.table_exists(("table",))
        open_delta.assert_called_once()


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "uri", ["s3://fixtures/data", "az://fixtures/data", "gs://fixtures/data"]
)
def test_delta_omits_every_listed_credential_option(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, uri: str, reverse: bool
) -> None:
    private = {
        key.upper(): f"{SECRET}-{index}"
        for index, key in enumerate(sorted(_CREDENTIAL_STORAGE_OPTION_KEYS))
    }
    public = {
        "unknown_option": "  literal value  ",
        "user_agent": "fixture-loader/1.0 (+https://example.test/project?sig=example)",
        "region": "",
    }
    options = public | private
    if reverse:
        options = dict(reversed(options.items()))
    path = tmp_path / "job.json"
    saved = _save(path, _arrow_source(), DeltaTableDatabase(uri, options))
    assert saved["database"]["storage_options"] == public
    output = path.read_text() + caplog.text
    assert all(secret not in output for secret in private.values())
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "endpoint",
    [
        " http://localhost/explicit ",
        "http:/localhost/explicit",
        "https://[broken",
        "https://user@127.0.0.1/",
        "https://user:@127.0.0.1/",
        "https://[::1]:8443/account",
        "https://example.test/account/user@domain",
        "https://example.test:8443/account?route=a%20b#fragment",
        "https://example.test/account?sig=&X-Amz-Signature",
        "proxy.example.test:3128",
    ],
)
def test_delta_azure_endpoint_passes_through_verbatim(
    tmp_path: Path, endpoint: str, reverse: bool
) -> None:
    uri = "az://fixtures/data"
    public = {
        "azure_storage_account_name": "fixtureaccount",
        "azure_storage_endpoint": endpoint,
        "azure_allow_http": "true",
    }
    if reverse:
        public = dict(reversed(public.items()))
    path = tmp_path / "job.json"
    saved = _save(path, _arrow_source(), DeltaTableDatabase(uri, public))
    assert saved["database"]["storage_options"] == public
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("root_uri", f"abfs://fixtures:{SECRET}@fixture.dfs.core.windows.net/data"),
        ("root_uri", f"az://fixtures/data?sig={SECRET}"),
        ("azure_storage_endpoint", f"https://fixture:{SECRET}@example.test"),
        ("azure_storage_endpoint", f"ht\ttps://fixture:{SECRET}@127.0.0.1/"),
        ("azure_storage_endpoint", f"https:\n//fixture:{SECRET}@127.0.0.1/"),
        ("azure_storage_endpoint", f"  https://fixture:{SECRET}@127.0.0.1/"),
        ("azure_storage_endpoint", f"HTTPS://fixture:{SECRET}@[::1]/"),
        ("azure_storage_endpoint", f"https://fixture:{SECRET}@[broken"),
        ("azure_storage_endpoint", f"https://[broken?%53IG={SECRET}"),
        ("azure_storage_endpoint", f"https://example.test?%53IG={SECRET}"),
        ("AWS_ENDPOINT_URL", f"https://example.test?X-Amz-Signature={SECRET}"),
        ("aws_endpoint_url_sts", f"https://example.test?X-Amz-Credential={SECRET}"),
        ("google_base_url", f"https://example.test?X-Goog-Signature={SECRET}"),
        ("azure_proxy_url", f"//fixture:{SECRET}@proxy.example.test:3128"),
        ("aws_container_credentials_relative_uri", f"/metadata?token={SECRET}"),
    ],
)
def test_delta_refuses_urls_with_credentials(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    name: str,
    value: str,
    reverse: bool,
) -> None:
    options = PUBLIC_OPTIONS | PRIVATE_OPTIONS
    uri = "az://fixtures/data"
    if name == "root_uri":
        uri = value
    else:
        options[name] = value
    if reverse:
        options = dict(reversed(options.items()))
    path = tmp_path / "job.json"
    with pytest.raises(ValueError, match=name) as failure:
        _save(path, _arrow_source(), DeltaTableDatabase(uri, options))
    assert not path.exists()
    assert SECRET not in str(failure.value) + caplog.text


@pytest.mark.parametrize(
    "name", ["cache?sig=weekly", "cache?token=demo", "logs@host:1"]
)
def test_delta_preserves_local_directory_and_reads_saved_table(
    tmp_path: Path, name: str
) -> None:
    root = tmp_path / name
    database = DeltaTableDatabase(root)
    payload = pa.table({"x": [1], "y": [2]})
    database.add_record(("table",), b"id", payload, flush=True)

    path = tmp_path / "job.json"
    saved = _save(path, _arrow_source(), database)
    assert saved["database"]["root_uri"] == str(root)
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    assert loaded.to_config()["root_uri"] == str(root)
    record = loaded.get_record_by_id(("table",), b"id")
    assert record is not None
    assert record.select(payload.column_names) == payload


@pytest.mark.parametrize(
    "root",
    [
        "relative/logs@host:1?sig=weekly",
        "file:///dir/x?sig=1",
        "file://localhost/dir/x?sig=1",
        r"C:\dir\x?sig=1",
        "C://dir/x?sig=1",
    ],
)
def test_delta_preserves_local_root_spelling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, root: str
) -> None:
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "job.json"
    saved = _save(path, _arrow_source(), DeltaTableDatabase(root))
    assert saved["database"]["root_uri"] == root
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    assert loaded.to_config()["root_uri"] == root


def test_delta_preserves_abfs_container_and_public_query(tmp_path: Path) -> None:
    uri = "abfs://fixtures@fixture.dfs.core.windows.net/data?route=a%20b"
    path = tmp_path / "job.json"
    saved = _save(path, _arrow_source(), DeltaTableDatabase(uri))
    assert saved["database"]["root_uri"] == uri
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    assert loaded.to_config()["root_uri"] == uri


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("arn_key", "session_key", "token_file_key"),
    [
        (
            "AWS_IAM_ROLE_ARN",
            "AWS_IAM_ROLE_SESSION_NAME",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
        ),
        (
            "AWS_S3_ASSUME_ROLE_ARN",
            "AWS_S3_ROLE_SESSION_NAME",
            "web_identity_token_file",
        ),
    ],
)
def test_delta_aws_role_settings_reach_backend_after_round_trip(
    tmp_path: Path, reverse: bool, arn_key: str, session_key: str, token_file_key: str
) -> None:
    uri = "s3://fixtures/data"
    public = {
        arn_key: "arn:aws:iam::123456789012:role/fixture",
        session_key: "fixture-session",
        token_file_key: str(tmp_path / "web-identity.jwt"),
        "AWS_REGION": "us-east-1",
    }
    private = {"AWS_EXTERNAL_ID": SECRET, "AWS_SECRET_ACCESS_KEY": SECRET}
    options = public | private
    if reverse:
        options = dict(reversed(options.items()))
    path = tmp_path / "job.json"
    bindings = _save(path, _arrow_source(), DeltaTableDatabase(uri, options))
    assert bindings["database"]["storage_options"] == public
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("public", [{}, PUBLIC_OPTIONS])
def test_delta_resave_keeps_credential_options_omitted(
    tmp_path: Path, reverse: bool, public: dict[str, str]
) -> None:
    uri = "s3://fixtures/data"
    options = public | PRIVATE_OPTIONS
    if reverse:
        options = dict(reversed(options.items()))
    path = tmp_path / "job.json"
    initial = _save(path, _arrow_source(), DeltaTableDatabase(uri, options))
    loaded = PipelineJob.load(path)
    assert isinstance(loaded.database, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.database.table_exists(("table",))
        open_table.assert_called_once_with(
            f"{uri}/table", storage_options=public or None
        )
    loaded.save(path)
    resaved = json.loads(path.read_text())["bindings"]["database"]
    assert (
        resaved.get("storage_options", {})
        == initial["database"].get("storage_options", {})
        == public
    )

    scoped = _save(path, _arrow_source(), loaded.database.at("scope", "nested"))
    assert scoped["database"].get("storage_options", {}) == public


@pytest.mark.usefixtures("postgres")
def test_postgres_job_database_and_source_wrappers(tmp_path: Path) -> None:
    path = tmp_path / "job.json"
    database = ConnectorArrowDatabase(PostgreSQLConnector(_dsn()))
    bindings = _save(path, _arrow_source(), database)
    connector = bindings["database"]["connector"]
    assert conninfo_to_dict(connector["dsn"]) == {
        "user": "user",
        "host": "localhost",
        "port": "5432",
        "dbname": "mydb",
        "passfile": "/tmp/test.pgpass",
    }
    assert PipelineJob.load(path, database=database).database is database

    generic = DBTableSource(
        PostgreSQLConnector(_dsn()), "records", source_id="data", tag_only_columns=True
    )
    (saved_generic,) = _save(path, generic)["sources"].values()
    assert saved_generic["connector"] == connector

    source = PostgreSQLTableSource(_dsn(), "records", tag_only_columns=True)
    (saved_source,) = _save(path, source)["sources"].values()
    assert saved_source["dsn"] == connector["dsn"]

    cached = CachedSource(source, cache_database=database)
    (saved_cached,) = _save(path, cached)["sources"].values()
    assert saved_cached["cache_database"]["connector"] == connector
    assert saved_cached["inner_source"] == saved_source

    for mapping in ({"t1": "copy1", "t2": "copy2"}, {"t2": "copy2", "t1": "copy1"}):
        derived = DerivedSource(source, tags_as_data=mapping, source_id="derived")
        (saved_derived,) = _save(path, derived)["sources"].values()
        assert saved_derived["origin"] == saved_source


@pytest.mark.parametrize("slot", ["database", "result_database"])
def test_legacy_delta_options_load_and_are_scrubbed_on_resave(
    tmp_path: Path, slot: str
) -> None:
    path = tmp_path / "job.json"
    _ = _save(path, _arrow_source())
    data = json.loads(path.read_text())
    config = DeltaTableDatabase(tmp_path / "delta").to_config()
    data["bindings"][slot] = {
        **config,
        "storage_options": PUBLIC_OPTIONS | PRIVATE_OPTIONS,
    }
    _ = path.write_text(json.dumps(data))
    with patch(
        "orcapod.databases.delta_lake_databases.parse_base_path",
        wraps=parse_base_path,
    ) as parse:
        loaded = PipelineJob.load(path)
        parse.assert_any_call(config["root_uri"], PUBLIC_OPTIONS | PRIVATE_OPTIONS)
    loaded.save(path)
    assert SECRET not in path.read_text()

    # An unresolved binding is retained for the next load, with its option
    # values subject to the same save policy as a live database.
    blocked = tmp_path / "blocked"
    blocked.touch()
    data["bindings"][slot]["root_uri"] = str(blocked / "delta")
    _ = path.write_text(json.dumps(data))
    loaded = PipelineJob.load(path)
    assert getattr(loaded, slot) is None
    loaded.save(path)
    raw = path.read_text()
    for secret in PRIVATE_OPTIONS.values():
        assert secret not in raw
    expected = {
        **data["bindings"][slot],
        "storage_options": PUBLIC_OPTIONS,
    }
    assert json.dumps(json.loads(raw)["bindings"][slot]) == json.dumps(expected)


def test_cached_source_fallback_scrubs_a_legacy_dsn(
    tmp_path: Path, postgres: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "job.json"
    source = PostgreSQLTableSource(_dsn(), "records", tag_only_columns=True)
    cached = CachedSource(source, cache_database=DeltaTableDatabase(tmp_path / "cache"))
    _ = _save(path, cached)
    data = json.loads(path.read_text())
    (config,) = data["bindings"]["sources"].values()
    config["inner_source"]["dsn"] = _dsn()
    _ = path.write_text(json.dumps(data))

    postgres.reset_mock()
    postgres.side_effect = RuntimeError(PASSWORD)
    loaded = CachedSource.from_config(config)
    postgres.assert_called_once_with(_dsn(), autocommit=False)
    saved = loaded.to_config()
    assert PASSWORD not in json.dumps(saved) + caplog.text
    assert SSL_PASSWORD not in json.dumps(saved) + caplog.text
    assert saved["inner_source"]["dsn"] == source.to_config()["dsn"]


@pytest.mark.parametrize("binding", ["postgresql", "delta", "nested"])
def test_resaving_clean_retained_blocks_preserves_settings(
    tmp_path: Path, postgres: MagicMock, binding: str
) -> None:
    path = tmp_path / "original.json"
    store = tmp_path / "store"
    database = DeltaTableDatabase(store, storage_options=PUBLIC_OPTIONS)
    source: RootSource
    if binding == "delta":
        source = _arrow_source()
    else:
        source = PostgreSQLTableSource(CLEAN_DSN, "records", tag_only_columns=True)
        if binding == "nested":
            source = CachedSource(
                DerivedSource(source, tags_as_data={"t1": "copy"}, source_id="derived"),
                cache_database=database,
            )
    _ = _save(path, source, database if binding == "delta" else None)
    data = json.loads(path.read_text())
    bindings = data["bindings"]
    (source_config,) = bindings["sources"].values()
    # Use the spelling and insertion order that the legacy writer emitted.
    if binding == "postgresql":
        source_config["dsn"] = CLEAN_DSN
    elif binding == "delta":
        bindings["database"]["storage_options"] = PUBLIC_OPTIONS
    else:
        source_config["inner_source"]["origin"]["dsn"] = CLEAN_DSN
        source_config["cache_database"]["storage_options"] = PUBLIC_OPTIONS
    _ = path.write_text(json.dumps(data, indent=2))

    store.rmdir()
    store.touch()
    postgres.side_effect = RuntimeError("connection unavailable")
    loaded = PipelineJob.load(path)
    if binding == "delta":
        assert loaded.database is None
    else:
        assert len(loaded.unbound_sources) == 1
    target = tmp_path / "resaved.json"
    loaded.save(target)
    field = "database" if binding == "delta" else "sources"
    saved = json.loads(target.read_text())["bindings"]
    if binding == "postgresql":
        (config,) = saved["sources"].values()
        assert conninfo_to_dict(config["dsn"]) == conninfo_to_dict(CLEAN_DSN)
        source_config["dsn"] = config["dsn"]
    elif binding == "nested":
        (config,) = saved["sources"].values()
        dsn = config["inner_source"]["origin"]["dsn"]
        assert conninfo_to_dict(dsn) == conninfo_to_dict(CLEAN_DSN)
        source_config["inner_source"]["origin"]["dsn"] = dsn
    assert json.dumps(saved[field], indent=2) == json.dumps(bindings[field], indent=2)


@pytest.mark.parametrize("dsn", [CLEAN_DSN, _dsn()])
def test_resaving_without_postgresql_extra_refuses(
    tmp_path: Path,
    postgres: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    dsn: str,
) -> None:
    path = tmp_path / "original.json"
    _ = _save(path, PostgreSQLTableSource(CLEAN_DSN, "records", tag_only_columns=True))
    data = json.loads(path.read_text())
    (slot,) = data["bindings"]["sources"]
    data["bindings"]["sources"][slot]["dsn"] = dsn
    _ = path.write_text(json.dumps(data))
    original_import = builtins.__import__

    def without_psycopg(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> object:
        if name == "psycopg" or name.startswith("psycopg."):
            raise ModuleNotFoundError(name=name)
        return original_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", without_psycopg)
    loaded = PipelineJob.load(path)
    assert loaded.unbound_sources == [slot]
    target = tmp_path / "resaved.json"
    with pytest.raises(ValueError, match="dsn.*psycopg") as failure:
        loaded.save(target)
    assert not target.exists()
    assert PASSWORD not in str(failure.value) + caplog.text


@pytest.mark.parametrize(
    "dsn", ["host=localhost password='broken " + PASSWORD, _dsn() + "&unknown=1"]
)
def test_resaving_invalid_postgresql_dsn_refuses(
    tmp_path: Path, postgres: MagicMock, caplog: pytest.LogCaptureFixture, dsn: str
) -> None:
    path = tmp_path / "original.json"
    _ = _save(path, PostgreSQLTableSource(CLEAN_DSN, "records", tag_only_columns=True))
    data = json.loads(path.read_text())
    (slot,) = data["bindings"]["sources"]
    data["bindings"]["sources"][slot]["dsn"] = dsn
    _ = path.write_text(json.dumps(data))
    loaded = PipelineJob.load(path)
    assert loaded.unbound_sources == [slot]
    target = tmp_path / "resaved.json"
    with pytest.raises(ValueError, match="dsn") as failure:
        loaded.save(target)
    assert not target.exists()
    assert failure.value.__context__ is None
    assert PASSWORD not in str(failure.value) + caplog.text


@pytest.mark.parametrize("reverse", [False, True])
def test_postgresql_job_save_uses_psycopg_conninfo(
    tmp_path: Path, postgres: MagicMock, caplog: pytest.LogCaptureFixture, reverse: bool
) -> None:
    options = [
        "host=localhost",
        f"password='{PASSWORD}'",
        "application_name='public label'",
        f"sslpassword={SSL_PASSWORD}",
        "dbname=mydb",
    ]
    oauth_secret = "synthetic-oauth-secret"
    if psycopg.pq.version() >= 180000:
        options.append(f"oauth_client_secret={oauth_secret}")
    if reverse:
        options.reverse()
    dsn = " ".join(options)
    source = PostgreSQLTableSource(dsn, "records", tag_only_columns=True)
    path = tmp_path / "job.json"
    with patch("psycopg.conninfo.conninfo_to_dict", wraps=conninfo_to_dict) as parse:
        bindings = _save(path, source)
        parse.assert_any_call(dsn)
    (saved,) = bindings["sources"].values()
    assert conninfo_to_dict(saved["dsn"]) == {
        "host": "localhost",
        "application_name": "public label",
        "dbname": "mydb",
    }
    assert PipelineJob.load(path).sources
    postgres.assert_called_with(saved["dsn"], autocommit=False)
    output = path.read_text() + caplog.text
    assert all(
        secret not in output for secret in (PASSWORD, SSL_PASSWORD, oauth_secret)
    )


@pytest.mark.parametrize("wrapper", ["table", "generic", "derived", "cached", "delta"])
def test_resaving_unresolved_legacy_source_omits_credentials(
    tmp_path: Path, postgres: MagicMock, wrapper: str
) -> None:
    path = tmp_path / "legacy.json"
    table = PostgreSQLTableSource(_dsn(), "records", tag_only_columns=True)
    source: RootSource = table
    if wrapper == "generic":
        source = DBTableSource(
            PostgreSQLConnector(_dsn()),
            "records",
            source_id="data",
            tag_only_columns=True,
        )
    elif wrapper == "derived":
        source = DerivedSource(table, tags_as_data={"t1": "copy"}, source_id="derived")
    elif wrapper == "cached":
        source = CachedSource(
            table, cache_database=ConnectorArrowDatabase(PostgreSQLConnector(_dsn()))
        )
    elif wrapper == "delta":
        source = CachedSource(
            table,
            cache_database=DeltaTableDatabase(
                tmp_path / "cache", storage_options=PUBLIC_OPTIONS | PRIVATE_OPTIONS
            ),
        )
    expected = _save(path, source)["sources"]
    data = json.loads(path.read_text())
    (legacy,) = data["bindings"]["sources"].values()
    if wrapper == "generic":
        legacy["connector"]["dsn"] = _dsn()
    elif wrapper == "derived":
        legacy["origin"]["dsn"] = _dsn()
    elif wrapper in ("cached", "delta"):
        legacy["inner_source"]["dsn"] = _dsn()
        if wrapper == "cached":
            legacy["cache_database"]["connector"]["dsn"] = _dsn()
        else:
            legacy["cache_database"]["storage_options"] = (
                PUBLIC_OPTIONS | PRIVATE_OPTIONS
            )
    else:
        legacy["dsn"] = _dsn()
    _ = path.write_text(json.dumps(data))

    if wrapper == "delta":
        # The cache's former directory can no longer be opened.
        (tmp_path / "cache").rmdir()
        (tmp_path / "cache").touch()
    postgres.side_effect = RuntimeError(PASSWORD)
    loaded = PipelineJob.load(path)
    assert set(loaded.unbound_sources) == set(expected)
    target = tmp_path / "resaved.json"
    loaded.save(target)
    raw = target.read_text()
    for secret in (*PRIVATE_OPTIONS.values(), PASSWORD, SSL_PASSWORD):
        assert secret not in raw
    assert json.loads(raw)["bindings"]["sources"] == expected


@pytest.mark.parametrize("slot", ["database", "result_database"])
def test_resaving_unknown_binding_warns_and_preserves_config(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, slot: str
) -> None:
    path = tmp_path / "job.json"
    _ = _save(path, _arrow_source())
    data = json.loads(path.read_text())
    (name,) = data["bindings"]["sources"]
    data["bindings"]["sources"][name]["source_type"] = "unavailable_plugin"
    data["bindings"][slot] = {"type": "unavailable_plugin", "option": SECRET}
    _ = path.write_text(json.dumps(data))
    loaded = PipelineJob.load(path)
    caplog.clear()
    loaded.save(path)
    bindings = json.loads(path.read_text())["bindings"]
    assert bindings["sources"] == data["bindings"]["sources"]
    assert bindings[slot] == data["bindings"][slot]
    assert f"bindings.sources[{name!r}]" in caplog.text
    assert f"bindings.{slot}" in caplog.text
    assert caplog.text.count("may hold credentials") == 2
    assert SECRET not in caplog.text


@pytest.mark.parametrize("slots", [("a", "b"), ("b", "a")])
@pytest.mark.usefixtures("postgres")
def test_password_removal_preserves_source_object_consistency(
    tmp_path: Path, slots: tuple[str, str]
) -> None:
    path = tmp_path / "job.json"
    with PipelineJob() as job:
        for slot in slots:
            _ = _arrow_source(slot).select_data_columns(
                ["x", "y"], label=f"select_{slot}"
            )
    a, b = slots
    first = PostgreSQLTableSource(_dsn(), "records", tag_only_columns=True)
    second = PostgreSQLTableSource(
        _dsn("other-password"), "records", tag_only_columns=True
    )
    assert first.to_config() == second.to_config()
    assert first.content_hash() == second.content_hash()
    with pytest.raises(InconsistentSourceError, match="distinct source objects"):
        job.bind(sources={a: first, b: second})

    job.bind(sources={a: first, b: first})
    job.save(path)
    loaded = PipelineJob.load(path)
    assert loaded.sources[a] is loaded.sources[b]

    # Older files that explicitly recorded different credentials still take
    # separate rebuild paths and are subject to the normal consistency check.
    legacy = json.loads(path.read_text())
    legacy["bindings"]["sources"][a]["dsn"] = _dsn()
    legacy["bindings"]["sources"][b]["dsn"] = _dsn("other-password")
    _ = path.write_text(json.dumps(legacy))
    with pytest.raises(InconsistentSourceError, match="distinct source objects"):
        _ = PipelineJob.load(path)

    second = PostgreSQLTableSource(
        _dsn("other-password"),
        "records",
        source_id="another-reading",
        tag_only_columns=True,
    )
    job.bind(sources={a: first, b: second})
    job.save(path)
    loaded = PipelineJob.load(path)
    assert loaded.sources[a] is not loaded.sources[b]
    assert loaded.sources[a].content_hash() == first.content_hash()
    assert loaded.sources[b].content_hash() == second.content_hash()
