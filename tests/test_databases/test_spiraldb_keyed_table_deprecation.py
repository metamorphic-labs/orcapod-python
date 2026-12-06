"""spiral-sdk's keyed-table deprecation is ignored for Orcapod's own opens only (ITL-1837).

spiral-sdk 0.16.79 and later warn on every keyed-table open, attributed to the module that
calls the SDK. These tests use the real spiral-sdk client, its native client replaced by a
stub, so the warning is the SDK's own and no service is called.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterator
from typing import Any
from unittest.mock import patch

import pytest

sp = pytest.importorskip("spiral")

from orcapod.databases.spiraldb_keyed import (  # noqa: E402  # after the skip
    connector as spiraldb_connector,
)
from orcapod.databases.spiraldb_keyed.connector import (  # noqa: E402  # after the skip
    SpiralDBKeyedConnector,
    SpiralDBTableNotFoundError,
)

MESSAGE = r"Keyed tables are deprecated\."


class _NativeTable:
    """What the SDK's keyed table handle reads from its native table."""

    resource_id = "tbl_1"
    version_id = "1"
    key_columns = ("k",)


class _NativeClient:
    """A native client that answers an open of table ``t`` and nothing else."""

    # The connector reads its service address when built (ITL-1789), as on the real
    # native client.
    api_url = "https://api.stub.invalid"

    def keyed_table(
        self, project: str, dataset: str, name: str, *, asof: int | None = None
    ) -> _NativeTable:
        """Open ``t``; any other name is not found, in the service's words."""
        if name == "t":
            return _NativeTable()
        raise sp.SpiralError(f"resource not found: {project}.{dataset}.{name}")

    def keyed_table_by_id(self, table_id: str, *, asof: int | None = None) -> Any:
        """Refuse every version: the tests stop at the open."""
        raise sp.SpiralError(f"no version {asof} of {table_id}")


class _Client(sp.Client):
    """spiral-sdk's client with the stub native client: its own methods run."""

    def __init__(self, **_: Any) -> None:  # pyright: ignore[reportMissingSuperCall]  # the SDK's would sign in
        """Hold the stub; sign in nowhere."""
        self._native = _NativeClient()


class _SDK:
    """The ``spiral`` module as the connector sees it, with the stubbed client."""

    Client = _Client
    SpiralError = sp.SpiralError


@pytest.fixture
def connector() -> Iterator[SpiralDBKeyedConnector]:
    """A connector on the real spiral-sdk client over the stub native client."""
    with (
        patch.object(spiraldb_connector, "sp", _SDK),
        patch.object(spiraldb_connector, "require_sign_in", lambda: None),
    ):
        made = SpiralDBKeyedConnector("p", "d")
        yield made
        made.close()


def test_orcapod_opens_keyed_tables_with_no_deprecation_warning(
    connector: SpiralDBKeyedConnector,
) -> None:
    """With every warning an error, Orcapod's opens of a table (by name, found and not
    found) and of a version (by id) raise what the stub raises, never the deprecation."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(SpiralDBTableNotFoundError):
            _ = connector.lookup_table("missing")
        table = connector.lookup_table("t")
        assert table.table_id == "tbl_1"
        with pytest.raises(sp.SpiralError, match="no version 2"):
            _ = table.arrow_schema(asof=2)


def test_a_direct_sdk_open_still_warns(connector: SpiralDBKeyedConnector) -> None:
    """The filter Orcapod installs covers its own module only: an open called from
    another module (this test), by name or by id, still warns, after Orcapod's open."""
    client = _Client()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _ = connector.lookup_table("t")  # installs Orcapod's filter
        with pytest.raises(DeprecationWarning, match=MESSAGE):
            _ = client.keyed_table("p", "d", "t")
        with pytest.raises(DeprecationWarning, match=MESSAGE):
            _ = client.keyed_table_by_id("tbl_1", asof=1)


def test_an_error_filter_added_after_an_open_does_not_reach_orcapods_opens(
    connector: SpiralDBKeyedConnector,
) -> None:
    """The first matching filter wins: an error filter added after Orcapod's first open
    ranks ahead of a filter that is merely present. Orcapod's later opens, by name and
    by id, still raise no warning and no misleading connection error."""
    with warnings.catch_warnings():
        table = connector.lookup_table("t")  # installs Orcapod's filter
        warnings.simplefilter("error")
        again = connector.lookup_table("t")
        assert again.table_id == "tbl_1"
        with pytest.raises(sp.SpiralError, match="no version 2"):
            _ = table.arrow_schema(asof=2)


def test_a_pytest_warns_block_after_an_open_records_no_deprecation(
    connector: SpiralDBKeyedConnector,
) -> None:
    """``pytest.warns`` adds an "always" filter; Orcapod's opens inside it, after an
    earlier open, record nothing of the SDK's deprecation."""
    with warnings.catch_warnings():
        table = connector.lookup_table("t")  # installs Orcapod's filter
        with pytest.warns(UserWarning, match="the block's own") as recorded:
            _ = connector.lookup_table("t")
            with pytest.raises(sp.SpiralError, match="no version 2"):
                _ = table.arrow_schema(asof=2)
            warnings.warn("the block's own", UserWarning, stacklevel=1)
        assert [type(w.message) for w in recorded] == [UserWarning]


def test_the_filter_is_kept_once_however_often_orcapod_opens(
    connector: SpiralDBKeyedConnector,
) -> None:
    """Moved to the front rather than added again: the filter list never grows."""
    with warnings.catch_warnings():
        for _ in range(3):
            _ = connector.lookup_table("t")
            warnings.simplefilter("error")
        _ = connector.lookup_table("t")
        assert warnings.filters[0] == spiraldb_connector._KEYED_TABLE_FILTER
        assert warnings.filters.count(spiraldb_connector._KEYED_TABLE_FILTER) == 1
