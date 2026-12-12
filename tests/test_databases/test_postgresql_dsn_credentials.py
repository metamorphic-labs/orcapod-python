"""A saved PostgreSQL connection string never chooses the reader's credential (ITL-2143).

Every reader-owned libpq parameter (a literal secret, or a setting that chooses or
controls a credential) is omitted on save and refused by ``from_config``. Values are
obviously fake placeholders: no test names a real credential file.
"""

from __future__ import annotations

from collections.abc import Iterator
from unittest.mock import MagicMock, patch
from urllib.parse import quote

import pytest

psycopg = pytest.importorskip("psycopg")

from psycopg.conninfo import conninfo_to_dict  # noqa: E402

from orcapod.databases import PostgreSQLConnector  # noqa: E402
from orcapod.databases.postgresql_connector import dsn_may_hold_secret  # noqa: E402
from orcapod.errors import SavedCredentialError  # noqa: E402
from orcapod.sources import PostgreSQLTableSource  # noqa: E402

# Listed here, independently of the implementation, from the libpq parameter list.
LITERAL_SECRETS = (
    "password",
    "sslpassword",
    "oauth_client_secret",
    "scram_client_key",
    "scram_server_key",
)
CREDENTIAL_SOURCES = (
    "passfile",
    "service",
    "servicefile",
    "sslcert",
    "sslkey",
    "sslcertmode",
    "krbsrvname",
    "gsslib",
    "gssdelegation",
    "oauth_issuer",
    "oauth_client_id",
    "oauth_scope",
    "sslkeylogfile",
)
READER_OWNED = LITERAL_SECRETS + CREDENTIAL_SOURCES

CONNECTION_SETTINGS = {
    "host": "localhost",
    "hostaddr": "127.0.0.1",
    "port": "5432",
    "dbname": "mydb",
    "user": "user",
    "options": "-c statement_timeout=0",
    "application_name": "app",
    "fallback_application_name": "fallback",
    "client_encoding": "UTF8",
    "connect_timeout": "5",
    "keepalives": "1",
    "keepalives_idle": "10",
    "keepalives_interval": "10",
    "keepalives_count": "3",
    "tcp_user_timeout": "0",
    "target_session_attrs": "any",
    "load_balance_hosts": "disable",
    "min_protocol_version": "3.0",
    "max_protocol_version": "3.0",
    "replication": "false",
    "sslmode": "prefer",
    "sslnegotiation": "postgres",
    "sslcompression": "0",
    "sslrootcert": "/nonexistent/placeholder-root.crt",
    "sslcrl": "/nonexistent/placeholder.crl",
    "sslcrldir": "/nonexistent/placeholder-crl-dir",
    "sslsni": "1",
    "ssl_min_protocol_version": "TLSv1.2",
    "ssl_max_protocol_version": "TLSv1.3",
    "gssencmode": "prefer",
    "channel_binding": "prefer",
    "require_auth": "scram-sha-256",
    "requirepeer": "postgres",
}

BASE_DSN = "host=localhost port=5432 dbname=mydb user=user"
BASE_OPTIONS = {"host": "localhost", "port": "5432", "dbname": "mydb", "user": "user"}


def _placeholder(parameter: str) -> str:
    """An obviously fake value, distinct for each parameter, findable in a message."""
    return f"PLACEHOLDER-{parameter.upper()}-VALUE"


def _known(parameter: str) -> bool:
    """Whether the installed libpq accepts ``parameter``."""
    return any(
        option.keyword.decode() == parameter
        for option in psycopg.pq.Conninfo.get_defaults()
    )


def _keyword_dsn(parameter: str) -> str:
    return f"{BASE_DSN} {parameter}={_placeholder(parameter)}"


def _uri_dsn(parameter: str) -> str:
    return (
        "postgresql://user@localhost:5432/mydb?"
        f"{parameter}={quote(_placeholder(parameter), safe='')}"
    )


@pytest.fixture
def connect() -> Iterator[MagicMock]:
    with patch("psycopg.connect") as mock_connect:
        mock_connect.return_value = MagicMock()
        yield mock_connect


def _require_known(parameter: str) -> None:
    if not _known(parameter):
        pytest.skip(f"the installed libpq does not accept {parameter!r}")


# ── Save ─────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("form", ["keyword", "uri"])
@pytest.mark.parametrize("parameter", READER_OWNED)
def test_connector_save_omits_reader_owned_parameter(
    connect: MagicMock, parameter: str, form: str
) -> None:
    _require_known(parameter)
    dsn = _keyword_dsn(parameter) if form == "keyword" else _uri_dsn(parameter)
    connector = PostgreSQLConnector(dsn)
    try:
        saved = connector.to_config()["dsn"]
    finally:
        connector._conn = None
    assert _placeholder(parameter) not in saved
    assert conninfo_to_dict(saved) == BASE_OPTIONS


@pytest.mark.parametrize("form", ["keyword", "uri"])
@pytest.mark.parametrize("parameter", READER_OWNED)
def test_resave_omits_reader_owned_parameter(parameter: str, form: str) -> None:
    """A retained connector or table-source config saved again omits it too."""
    _require_known(parameter)
    dsn = _keyword_dsn(parameter) if form == "keyword" else _uri_dsn(parameter)
    connector = PostgreSQLConnector.config_for_resave(
        {"connector_type": "postgresql", "dsn": dsn}
    )
    source = PostgreSQLTableSource.config_for_resave(
        {"source_type": "postgresql_table", "dsn": dsn, "table_name": "records"}
    )
    for saved in (connector["dsn"], source["dsn"]):
        assert _placeholder(parameter) not in saved
        assert conninfo_to_dict(saved) == BASE_OPTIONS


@pytest.mark.parametrize("reverse", [False, True])
def test_save_omits_several_reader_owned_parameters(
    connect: MagicMock, reverse: bool
) -> None:
    parameters = ["passfile", "sslkey", "service"]
    if reverse:
        parameters.reverse()
    dsn = " ".join([BASE_DSN, *(f"{name}={_placeholder(name)}" for name in parameters)])
    connector = PostgreSQLConnector(dsn)
    try:
        assert conninfo_to_dict(connector.to_config()["dsn"]) == BASE_OPTIONS
    finally:
        connector._conn = None


def test_save_keeps_every_connection_setting() -> None:
    known = {key: value for key, value in CONNECTION_SETTINGS.items() if _known(key)}
    dsn = " ".join(f"{key}='{value}'" for key, value in known.items())
    saved = PostgreSQLConnector.config_for_resave(
        {"connector_type": "postgresql", "dsn": dsn}
    )["dsn"]
    assert conninfo_to_dict(saved) == known
    assert not dsn_may_hold_secret(saved)


# ── Load ─────────────────────────────────────────────────────────────────────


def _load_both(dsn: str) -> list[SavedCredentialError]:
    """Load ``dsn`` as a saved connector and as a saved table source."""
    failures: list[SavedCredentialError] = []
    with pytest.raises(SavedCredentialError) as connector:
        PostgreSQLConnector.from_config({"connector_type": "postgresql", "dsn": dsn})
    failures.append(connector.value)
    with pytest.raises(SavedCredentialError) as source:
        PostgreSQLTableSource.from_config(
            {
                "source_type": "postgresql_table",
                "source_name": "input",
                "source_name_given": True,
                "dsn": dsn,
                "table_name": "records",
                "tag_columns": ["id"],
                "tag_only_columns": ["id"],
            }
        )
    failures.append(source.value)
    return failures


@pytest.mark.parametrize("form", ["keyword", "uri"])
@pytest.mark.parametrize("parameter", READER_OWNED)
def test_load_refuses_reader_owned_parameter(
    connect: MagicMock, parameter: str, form: str
) -> None:
    dsn = _keyword_dsn(parameter) if form == "keyword" else _uri_dsn(parameter)
    assert dsn_may_hold_secret(dsn)
    for failure in _load_both(dsn):
        message = str(failure)
        assert _placeholder(parameter) not in message
        assert "localhost" not in message
        if _known(parameter):
            assert f"'{parameter}'" in message
        else:
            # A keyword this libpq does not know: the string cannot be checked.
            assert "cannot be checked" in message
    connect.assert_not_called()


@pytest.mark.parametrize("reverse", [False, True])
def test_load_names_several_parameters_sorted(
    connect: MagicMock, reverse: bool
) -> None:
    parameters = ["sslkey", "passfile", "password"]
    if reverse:
        parameters.reverse()
    dsn = " ".join([BASE_DSN, *(f"{name}={_placeholder(name)}" for name in parameters)])
    for failure in _load_both(dsn):
        message = str(failure)
        assert "'passfile', 'password', 'sslkey'" in message
        for name in parameters:
            assert _placeholder(name) not in message
    connect.assert_not_called()


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresq://user:PLACEHOLDER-PASSWORD-VALUE@localhost/db",
        "host=localhost\0passfile=PLACEHOLDER-PASSFILE-VALUE",
        "host=localhost notaparameter=PLACEHOLDER-UNKNOWN-VALUE",
    ],
    ids=["bad-scheme", "nul", "unknown-keyword"],
)
def test_load_refuses_an_unparseable_string_naming_nothing(
    connect: MagicMock, dsn: str
) -> None:
    for failure in _load_both(dsn):
        message = str(failure)
        assert "cannot be checked" in message
        assert "PLACEHOLDER" not in message
        assert "localhost" not in message
    connect.assert_not_called()


def test_load_accepts_every_connection_setting(connect: MagicMock) -> None:
    known = {key: value for key, value in CONNECTION_SETTINGS.items() if _known(key)}
    dsn = " ".join(f"{key}='{value}'" for key, value in known.items())
    connector = PostgreSQLConnector.from_config(
        {"connector_type": "postgresql", "dsn": dsn}
    )
    connector._conn = None
    connect.assert_called_once_with(dsn, autocommit=False)


def test_a_live_connector_keeps_its_own_credential_settings(connect: MagicMock) -> None:
    """Only save and load apply the rule: the author's own string connects as given."""
    dsn = _keyword_dsn("passfile")
    connector = PostgreSQLConnector(dsn)
    connector._conn = None
    connect.assert_called_once_with(dsn, autocommit=False)
