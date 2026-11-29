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
from orcapod.databases import postgresql_connector
from orcapod.databases.delta_lake_databases import (
    _SAVED_STORAGE_OPTION_VALUES,
    _URL_STORAGE_OPTION_KEYS,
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
    "unknown": "synthetic-unknown",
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
        private = {key: None for key in list(PRIVATE_OPTIONS)[:3]}
    else:
        options = PUBLIC_OPTIONS | PRIVATE_OPTIONS
        if reverse:
            options = dict(reversed(options.items()))
        database = DeltaTableDatabase(tmp_path / "delta", storage_options=options)
        public = PUBLIC_OPTIONS
        private = dict.fromkeys(PRIVATE_OPTIONS)

    path = tmp_path / "job.json"
    bindings = _save(path, _arrow_source(), database)
    assert bindings["database"]["storage_options"] == public | private

    loaded_database = PipelineJob.load(path).database
    assert isinstance(loaded_database, DeltaTableDatabase)
    assert loaded_database.to_config()["storage_options"] == public | private
    assert PipelineJob.load(path, database=database).database is database

    bindings = _save(path, CachedSource(_arrow_source(), cache_database=database))
    (cached,) = bindings["sources"].values()
    assert cached["cache_database"]["storage_options"] == public | private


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
    private = dict.fromkeys((*private_keys, "unknown_option"), SECRET)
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
    assert json.loads(raw)["bindings"]["database"]["storage_options"] == (
        public | dict.fromkeys(private)
    )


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


@pytest.mark.parametrize(
    "uri", ["s3://fixtures/data", "az://fixtures/data", "gs://fixtures/data"]
)
@pytest.mark.parametrize(
    "key", sorted(_SAVED_STORAGE_OPTION_VALUES - _URL_STORAGE_OPTION_KEYS)
)
def test_delta_non_url_options_preserve_text(
    tmp_path: Path, uri: str, key: str
) -> None:
    value = "fixture-loader/1.0 (+https://example.test/project?sig=example; ops@example.test)"
    public = {key: value}
    path = tmp_path / "job.json"
    bindings = _save(
        path, _arrow_source(), DeltaTableDatabase(uri, public | PRIVATE_OPTIONS)
    )
    assert bindings["database"]["storage_options"] == public | dict.fromkeys(
        PRIVATE_OPTIONS
    )
    assert SECRET not in path.read_text()
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


@pytest.mark.parametrize("reverse", [False, True])
def test_delta_saved_urls_strip_credentials_and_keep_routing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, reverse: bool
) -> None:
    uri = "az://fixtures/data"
    public = {
        "azure_storage_account_name": "fixtureaccount",
        "azure_storage_endpoint": "https://storage.example.test:8443/account?route=a%20b",
        "azure_identity_endpoint": "https://identity.example.test/tenant",
        "azure_proxy_url": "proxy.example.test:3128",
    }
    options = public | {
        "azure_storage_endpoint": (
            f"https://fixture-user:{SECRET}@storage.example.test:8443/account"
            "?route=a%20b&%53IG=synthetic-sas-signature"
        ),
        "azure_identity_endpoint": (
            "https://identity.example.test/tenant?X-Amz-Signature=synthetic-signature"
            "&X-Goog-Credential=synthetic-credential&ACCESS_TOKEN=synthetic-token"
        ),
        "azure_proxy_url": f"fixture-proxy-user:{SECRET}@proxy.example.test:3128",
        "azure_authority_host": f"https://[broken-{SECRET}",
    }
    if reverse:
        options = dict(reversed(options.items()))
    path = tmp_path / "job.json"
    bindings = _save(path, _arrow_source(), DeltaTableDatabase(uri, options))
    raw = path.read_text()
    for credential in (
        "fixture-user",
        "fixture-proxy-user",
        "synthetic-sas-signature",
        "synthetic-signature",
        "synthetic-credential",
        "synthetic-token",
    ):
        assert credential not in raw
    assert bindings["database"]["storage_options"] == public | {
        "azure_authority_host": None,
    }
    assert (
        "Omitted malformed Delta storage option URL for azure_authority_host"
        in caplog.text
    )
    assert SECRET not in caplog.text
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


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
    assert bindings["database"]["storage_options"] == public | dict.fromkeys(private)
    loaded = PipelineJob.load(path).database
    assert isinstance(loaded, DeltaTableDatabase)
    with patch("deltalake.DeltaTable", side_effect=TableNotFoundError) as open_table:
        assert not loaded.table_exists(("table",))
        open_table.assert_called_once_with(f"{uri}/table", storage_options=public)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("public", [{}, PUBLIC_OPTIONS])
def test_delta_resave_keeps_redacted_option_names(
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
    assert json.dumps(resaved["storage_options"]) == json.dumps(
        initial["database"]["storage_options"]
    )

    scoped = _save(path, _arrow_source(), loaded.database.at("scope", "nested"))
    assert scoped["database"]["storage_options"] == public | dict.fromkeys(
        PRIVATE_OPTIONS
    )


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
        "storage_options": PUBLIC_OPTIONS | dict.fromkeys(PRIVATE_OPTIONS),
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
def test_resaving_clean_retained_blocks_preserves_saved_bytes(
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
    assert json.dumps(json.loads(target.read_text())["bindings"][field], indent=2) == (
        json.dumps(bindings[field], indent=2)
    )


@pytest.mark.parametrize(
    ("legacy_dsn", "saved_dsn"),
    [
        pytest.param(CLEAN_DSN, CLEAN_DSN, id="clean-uri"),
        pytest.param(
            "  host = localhost  application_name='password=public label' user=user",
            "  host = localhost  application_name='password=public label' user=user",
            id="clean-conninfo",
        ),
        pytest.param(
            "postgres://u%3As:secret%2Fword@localhost:5432/mydb?"
            "application_name=app%20name&%70assword=query-secret&"
            "%73slpassword=ssl-secret&connect_timeout=3",
            "postgres://u%3As@localhost:5432/mydb?"
            "application_name=app%20name&connect_timeout=3",
            id="credential-uri",
        ),
        pytest.param(
            "host=localhost password = 'secret\\' word' "
            "application_name='password=public label' sslpassword=ssl\\ secret "
            "user=user password=''oauth_client_secret='oauth marker'",
            "host=localhost  application_name='password=public label'  user=user ",
            id="credential-conninfo",
        ),
    ],
)
def test_resaving_without_postgresql_extra_keeps_rebuildable_dsn(
    tmp_path: Path,
    postgres: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    legacy_dsn: str,
    saved_dsn: str,
) -> None:
    path = tmp_path / "original.json"
    source = PostgreSQLTableSource(CLEAN_DSN, "records", tag_only_columns=True)
    _ = _save(path, source)
    data = json.loads(path.read_text())
    (slot,) = data["bindings"]["sources"]
    data["bindings"]["sources"][slot]["dsn"] = legacy_dsn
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

    target = tmp_path / "resaved.json"
    with monkeypatch.context() as scoped:
        scoped.setattr(builtins, "__import__", without_psycopg)
        loaded = PipelineJob.load(path)
        assert loaded.unbound_sources == [slot]
        loaded.save(target)

    actual = json.loads(target.read_text())["bindings"]["sources"][slot]["dsn"]
    assert actual == saved_dsn
    restored = PipelineJob.load(target)
    assert list(restored.sources) == [slot]
    postgres.assert_called_with(saved_dsn, autocommit=False)


@pytest.mark.parametrize(
    ("dsn", "saved_dsn"),
    [
        pytest.param(
            "  host = localhost sslmode=require sslnegotiation=direct  ",
            "  host = localhost sslmode=require sslnegotiation=direct  ",
            id="clean-conninfo",
        ),
        pytest.param(
            "postgresql://u%3As@localhost/mydb?sslmode=require&sslnegotiation=direct",
            "postgresql://u%3As@localhost/mydb?sslmode=require&sslnegotiation=direct",
            id="clean-uri",
        ),
        pytest.param(
            "host=localhost password='secret\\' word' sslmode=require sslnegotiation=direct",
            "host=localhost  sslmode=require sslnegotiation=direct",
            id="credential-conninfo",
        ),
        pytest.param(
            "postgresql://u%3As:secret%2Fword@localhost/mydb?"
            "sslmode=require&%70assword=query-secret&sslnegotiation=direct",
            "postgresql://u%3As@localhost/mydb?sslmode=require&sslnegotiation=direct",
            id="credential-uri",
        ),
    ],
)
def test_resaving_with_older_libpq_keeps_rebuildable_dsn(
    tmp_path: Path,
    postgres: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    dsn: str,
    saved_dsn: str,
) -> None:
    original_parse = postgresql_connector._parse_dsn

    def modern_parse(conninfo: str) -> list[psycopg.pq.ConninfoOption]:
        # Allow the newer option even on test installations with older libpq.
        compatible = conninfo.replace("&sslnegotiation=direct", "").replace(
            " sslnegotiation=direct", ""
        )
        return original_parse(compatible)

    def older_parse(conninfo: str) -> list[psycopg.pq.ConninfoOption]:
        if "sslnegotiation=direct" in conninfo:
            raise psycopg.ProgrammingError("Invalid PostgreSQL connection string.")
        return original_parse(conninfo)

    monkeypatch.setattr(postgresql_connector, "_parse_dsn", modern_parse)
    path = tmp_path / "original.json"
    source = PostgreSQLTableSource(CLEAN_DSN, "records", tag_only_columns=True)
    _ = _save(path, source)
    data = json.loads(path.read_text())
    (slot,) = data["bindings"]["sources"]
    data["bindings"]["sources"][slot]["dsn"] = dsn
    _ = path.write_text(json.dumps(data))

    target = tmp_path / "resaved.json"
    with monkeypatch.context() as scoped:
        scoped.setattr(postgresql_connector, "_parse_dsn", older_parse)
        loaded = PipelineJob.load(path)
        assert loaded.unbound_sources == [slot]
        loaded.save(target)

    assert (
        json.loads(target.read_text())["bindings"]["sources"][slot]["dsn"] == saved_dsn
    )
    restored = PipelineJob.load(target)
    assert list(restored.sources) == [slot]
    postgres.assert_called_with(saved_dsn, autocommit=False)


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
