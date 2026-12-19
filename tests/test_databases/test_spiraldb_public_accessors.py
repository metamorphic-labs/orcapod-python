"""Public read-only accessors of SpiralDB sources, connectors and databases (ITL-2267).

Runs against the disk-backed pyspiral fake, on synthetic data.
"""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases import (
    ConnectorArrowDatabase,
    SpiralDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed import default_service_address, sign_in
from orcapod.errors import (
    SpiralDBSignInError,
    TableSchemaError,
    UnrecordedTableSchemaWarning,
)
from orcapod.sources import (
    SpiralDBReadTooLargeError,
    SpiralDBScanTooLargeError,
    SpiralDBTableSource,
    SpiralDBTooManyRowsError,
)
from tests.test_databases import fake_spiral_sdk as fake

_PROJECT = "accessor-sample"

_SCHEMA = pa.schema(
    [
        pa.field("unit", pa.large_string(), False),
        pa.field("t", pa.int64(), False),
        pa.field("value", pa.float64(), False),
        pa.field("label", pa.large_string(), False),
    ]
)


def _rows(n: int = 6) -> pa.Table:
    """``n`` rows over two units, keyed by ``unit`` and ``t``, with two value columns."""
    return pa.Table.from_pylist(
        [
            {"unit": f"u{i % 2}", "t": i, "value": float(i), "label": f"x{i}"}
            for i in range(n)
        ],
        schema=_SCHEMA,
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Project ``p`` with ``readings`` (key unit, t) in ``default`` and ``other``."""
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject(_PROJECT)
        for dataset in ("default", "other"):
            for name in ("readings", "events"):
                made.create_table(
                    f"{dataset}.{name}",
                    key_schema=[_SCHEMA.field("unit"), _SCHEMA.field("t")],
                ).write(_rows())
        fake.migrate(_PROJECT, {"readings": _SCHEMA, "events": _SCHEMA})
        fake.migrate(
            _PROJECT, {"readings": _SCHEMA, "events": _SCHEMA}, dataset="other"
        )
        fake.scan_log.clear()
        fake.count_log.clear()
        yield made
        # The fake's logs are process-wide: leave them empty for the next test.
        fake.scan_log.clear()
        fake.count_log.clear()


# ------------------------------------------------------------------ the source


@pytest.mark.parametrize(
    ("dataset", "table"),
    [("default", "readings"), ("other", "events"), ("other", "readings")],
)
def test_a_source_names_its_project_and_table(
    project: Any, dataset: str, table: str
) -> None:
    """A source gives its project and SpiralDB's full table name, per dataset and table."""
    source = SpiralDBTableSource(
        _PROJECT, table, dataset=dataset, tag_only_columns=True
    )
    assert source.project_id == _PROJECT
    assert source.table_identifier == f"{_PROJECT}.{dataset}.{table}"


def test_the_accessors_are_read_only(project: Any) -> None:
    """The location properties of a source cannot be assigned."""
    source = SpiralDBTableSource(_PROJECT, "readings", tag_only_columns=True)
    with pytest.raises(AttributeError):
        source.project_id = "q"  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.raises(AttributeError):
        source.table_identifier = "elsewhere.default.readings"  # pyright: ignore[reportAttributeAccessIssue]


def test_a_restricted_copy_keeps_the_location(project: Any) -> None:
    """``where()`` gives a copy at the same project and table."""
    source = SpiralDBTableSource(
        _PROJECT, "readings", dataset="other", tag_only_columns=True
    )
    restricted = source.where(unit="u1")
    assert (restricted.project_id, restricted.table_identifier) == (
        _PROJECT,
        f"{_PROJECT}.other.readings",
    )


@pytest.mark.parametrize(
    "spelling",
    [
        "https://api.fake.invalid/",
        "HTTPS://API.Fake.Invalid",
        "https://api.fake.invalid:443",
    ],
)
def test_service_addresses_are_normalized(project: Any, spelling: str) -> None:
    """Two spellings of one address give one service address (Q9).

    Checked on the source and on its connector.
    """
    overrides = {"server.url": spelling}
    source = SpiralDBTableSource(
        _PROJECT, "readings", overrides=overrides, tag_only_columns=True
    )
    with SpiralDBKeyedConnector(_PROJECT, overrides=overrides) as connector:
        assert connector.service_address() == "https://api.fake.invalid"
    assert source.service_address() == "https://api.fake.invalid"


def test_a_closed_source_refuses_its_service_address(project: Any) -> None:
    """A closed source raises ``RuntimeError``; its location properties still answer."""
    source = SpiralDBTableSource(_PROJECT, "readings", tag_only_columns=True)
    source.close()
    with pytest.raises(RuntimeError, match="closed"):
        _ = source.service_address()
    # The configuration is still readable.
    assert source.project_id == _PROJECT
    assert source.table_identifier == f"{_PROJECT}.default.readings"


# ------------------------------------------------------------------ refused reads


def test_too_many_rows_names_the_source_and_takes_a_note(project: Any) -> None:
    """The row-cap refusal names its source, keeps its message, and takes a caller's note."""
    source = SpiralDBTableSource(
        _PROJECT, "readings", max_rows=3, tag_only_columns=True
    )
    with pytest.raises(SpiralDBTooManyRowsError) as caught:
        try:
            _ = source.as_table()
        except SpiralDBReadTooLargeError as exc:
            exc.add_note(f"While reading {exc.source.table_identifier}.")
            raise
    error = caught.value
    assert isinstance(error, SpiralDBReadTooLargeError)
    assert isinstance(error, ValueError)
    assert not isinstance(error, SpiralDBScanTooLargeError)
    assert error.source is source
    assert "max_rows=3" in str(error)
    assert error.__notes__ == [f"While reading {_PROJECT}.default.readings."]


def test_too_many_rows_names_the_restricted_copy(project: Any) -> None:
    """A restricted copy's refusal names that copy, not the source it was made from."""
    restricted = SpiralDBTableSource(
        _PROJECT, "readings", max_rows=2, tag_only_columns=True
    ).where(unit="u1")
    with pytest.raises(SpiralDBTooManyRowsError) as caught:
        _ = list(restricted.iter_data())
    assert caught.value.source is restricted


def test_the_error_source_is_read_only(project: Any) -> None:
    """The ``source`` of a read-too-large error cannot be assigned."""
    source = SpiralDBTableSource(
        _PROJECT, "readings", max_rows=1, tag_only_columns=True
    )
    with pytest.raises(SpiralDBTooManyRowsError) as caught:
        _ = source.as_table()
    with pytest.raises(AttributeError):
        caught.value.source = source  # pyright: ignore[reportAttributeAccessIssue]


def test_the_old_errors_are_gone() -> None:
    """The replaced errors are not left in ``orcapod.errors`` (no alias)."""
    import orcapod.errors as errors

    assert not hasattr(errors, "SourceTooLargeError")
    assert not hasattr(errors, "SpiralDBScanTooLargeError")


# ------------------------------------------------------------------ the connector


@pytest.mark.parametrize("dataset", ["default", "other"])
def test_a_connector_names_its_project_after_close(project: Any, dataset: str) -> None:
    """A connector's project is configuration: readable before and after ``close()``."""
    connector = SpiralDBKeyedConnector(_PROJECT, dataset=dataset)
    assert connector.project_id == _PROJECT
    connector.close()
    assert connector.project_id == _PROJECT
    with pytest.raises(RuntimeError, match="closed"):
        _ = connector.service_address()


def test_listing_reads_no_schema_table(project: Any) -> None:
    """``get_table_names`` is SpiralDB's own listing, reading no schema table (Q5).

    An incomplete schema table, which any read of it refuses, does not stop it.
    """
    project.create_table(
        "partial.readings", key_schema=[_SCHEMA.field("unit"), _SCHEMA.field("t")]
    ).write(_rows())
    fake.migrate(_PROJECT, {"readings": _SCHEMA}, dataset="partial", complete=False)
    with SpiralDBKeyedConnector(_PROJECT, dataset="partial") as connector:
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert connector.get_table_names() == ["readings"]
        with pytest.raises(TableSchemaError):
            connector.check_schema_table()


def test_listing_does_not_warn_about_gone_tables(project: Any) -> None:
    """Tables the schema table records but the dataset lost warn only on the explicit check."""
    project.drop_table("default.events")
    with SpiralDBKeyedConnector(_PROJECT) as connector:
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert connector.get_table_names() == ["readings"]
        with pytest.warns(
            UnrecordedTableSchemaWarning, match="no longer holds.*events"
        ):
            connector.check_schema_table()


def test_a_consistent_schema_table_checks_silently(project: Any) -> None:
    """A complete, consistent schema table passes the check with no warning."""
    for dataset in ("default", "other"):
        with SpiralDBKeyedConnector(_PROJECT, dataset=dataset) as connector:
            with warnings.catch_warnings():
                warnings.simplefilter("error")
                connector.check_schema_table()


def test_a_writable_connector_refuses_the_listing_and_the_check(
    project: Any,
) -> None:
    """A writable connector refuses both the listing and the schema table check."""
    with SpiralDBKeyedConnector(_PROJECT, dataset="w", writable=True) as connector:
        with pytest.raises(ValueError, match="writable"):
            _ = connector.get_table_names()
        with pytest.raises(ValueError, match="writable"):
            connector.check_schema_table()


def test_a_closed_connector_refuses_the_listing_and_the_check(project: Any) -> None:
    """A closed connector refuses both the listing and the schema table check."""
    connector = SpiralDBKeyedConnector(_PROJECT)
    connector.close()
    with pytest.raises(RuntimeError, match="closed"):
        _ = connector.get_table_names()
    with pytest.raises(RuntimeError, match="closed"):
        connector.check_schema_table()


# ------------------------------------------------------------------ the database


def test_a_spiral_database_gives_its_connector(project: Any) -> None:
    """A SpiralDB database gives its keyed connector, shared by its views."""
    database = SpiralDatabase(_PROJECT, "w")
    assert isinstance(database, ConnectorArrowDatabase)
    connector = database.connector
    assert isinstance(connector, SpiralDBKeyedConnector)
    assert connector.project_id == _PROJECT
    assert connector.service_address() == "https://api.fake.invalid"
    # Views share the connector.
    assert database.at("a").connector is connector
    assert database.at("a", "b").at("c").connector is connector


# ------------------------------------------------------- default_service_address


def test_the_default_address_is_where_a_connector_without_override_goes(
    project: Any,
) -> None:
    """The default address equals the connector's and the source's, normalized."""
    default = default_service_address()
    assert default == "https://api.fake.invalid"
    with SpiralDBKeyedConnector(_PROJECT) as connector:
        assert connector.service_address() == default
    source = SpiralDBTableSource(_PROJECT, "readings", tag_only_columns=True)
    assert source.service_address() == default


def test_an_override_does_not_change_the_default_address(project: Any) -> None:
    """A connector with a saved override reaches its own address; the default stays."""
    overrides = {"server.url": "https://Other.Fake.Invalid:8443/"}
    with SpiralDBKeyedConnector(_PROJECT, overrides=overrides) as connector:
        assert connector.service_address() == "https://other.fake.invalid:8443"
    assert default_service_address() == "https://api.fake.invalid"


_SIGN_IN_VARIABLES = (
    "SPIRAL_TOKEN",
    "SPIRAL_WORKLOAD_ID",
    "SPIRAL_CLIENT_ID",
    "SPIRAL_PRIVATE_KEY",
    "SPIRAL_CLIENT_SECRET",
    "SPIRAL_AUTH_FILE",
    "SPIRAL__DEV",
    "XDG_CONFIG_HOME",
)


def test_no_sign_in_is_refused_as_a_connector_refuses(
    project: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no credential and an empty home, both raise ``SpiralDBSignInError``."""
    for name in _SIGN_IN_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    # The fake skips the sign-in check; put the real one back, undone before the
    # fake is removed so its own patch is what the fake's removal restores.
    with monkeypatch.context() as patched:
        patched.setattr(connector_module, "require_sign_in", sign_in.require_sign_in)
        with pytest.raises(SpiralDBSignInError):
            _ = default_service_address()
        with pytest.raises(SpiralDBSignInError):
            _ = SpiralDBKeyedConnector(_PROJECT).service_address()


def test_no_sdk_is_refused_as_a_connector_refuses(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``spiral`` module that is not spiral-sdk raises ``ImportError`` in both."""
    # Undone before the fake is removed, which restores the real module.
    with monkeypatch.context() as patched:
        patched.setattr(connector_module, "sp", object())
        with pytest.raises(ImportError, match="spiral-sdk"):
            _ = default_service_address()
        with pytest.raises(ImportError, match="spiral-sdk"):
            _ = SpiralDBKeyedConnector(_PROJECT).service_address()
