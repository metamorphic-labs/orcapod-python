"""A source's build reads the dataset's schema table while it opens its table (ITL-1801).

The two round trips are independent, so the schema-table read runs on a worker thread
made for the build and joined before the constructor returns. These tests pin what must
not change: the error raised (class, message and notes, also when both reads fail), the
rows, and that no thread outlives the build, also in a forked child.
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBConnector
from orcapod.databases import spiraldb_connector as connector_module
from orcapod.databases import spiraldb_schema_table as schema_table_module
from orcapod.databases.spiraldb_schema_table import SCHEMA_TABLE
from orcapod.errors import TableSchemaError
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk

_PROJECT = "first-build"
_THREAD_PREFIX = "orcapod-spiraldb-schema-table"
_SCHEMA = pa.schema(
    [
        pa.field("subject", pa.large_string(), nullable=False),
        pa.field("k", pa.int64(), nullable=False),
        pa.field("x", pa.int64(), nullable=False),
        pa.field("y", pa.large_string(), nullable=True),
    ]
)


@pytest.fixture(autouse=True)
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A fake project with table ``default.t``, and a process with no client or rows
    kept yet: every build here is the first."""
    monkeypatch.setattr(
        connector_module, "_clients", connector_module.WeakValueDictionary()
    )
    monkeypatch.setattr(connector_module, "_kept_rows", {})
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
            "default.t",
            key_schema=pa.schema([_SCHEMA.field("subject"), _SCHEMA.field("k")]),
        )
        table.write(
            pa.table(
                {
                    "subject": ["s0", "s1", "s0"],
                    "k": [0, 1, 2],
                    "x": [0, 10, 20],
                    "y": ["v0", None, "v2"],
                },
                schema=_SCHEMA,
            )
        )
        table.record(_SCHEMA)
        yield


def _build(**kwargs: Any) -> SpiralDBTableSource:  # pyright: ignore[reportExplicitAny]  # options
    return SpiralDBTableSource(_PROJECT, "t", tag_only_columns=True, **kwargs)


def _schema_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith(_THREAD_PREFIX)]


def _sequential_error() -> BaseException:
    """The error of the sequential read: the table opened, then its schema-table row."""
    connector = SpiralDBConnector(_PROJECT)
    try:
        with pytest.raises(BaseException) as exc:  # noqa: PT011 - compared below
            connector.lookup_table("t").arrow_schema()
    finally:
        connector.close()
    return exc.value


def _same_error(found: BaseException, expected: BaseException) -> None:
    assert type(found) is type(expected)
    assert str(found) == str(expected)
    assert getattr(found, "__notes__", []) == getattr(expected, "__notes__", [])


def _fail_on(
    monkeypatch: pytest.MonkeyPatch,
    cls: type,
    name: str,
    error: Callable[[], BaseException],
    when: Callable[..., bool],  # pyright: ignore[reportExplicitAny]
) -> None:
    """Make ``cls.name`` raise ``error()`` on the calls ``when`` picks."""
    original = getattr(cls, name)

    def failing(*args: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportExplicitAny]
        if when(*args, **kwargs):
            raise error()
        return original(*args, **kwargs)

    monkeypatch.setattr(cls, name, failing)


def _is_schema_table_scan(handle: Any, *args: Any, **kwargs: Any) -> bool:  # pyright: ignore[reportExplicitAny]
    return handle._table["name"] == SCHEMA_TABLE  # pyright: ignore[reportPrivateUsage]


def _is_user_table_open(
    client: Any, project: str, dataset: str, name: str, **kwargs: Any
) -> bool:  # pyright: ignore[reportExplicitAny]
    return name != SCHEMA_TABLE


def _is_user_table_schema(handle: Any) -> bool:  # pyright: ignore[reportExplicitAny]
    return handle._table["name"] != SCHEMA_TABLE  # pyright: ignore[reportPrivateUsage]


def test_the_schema_table_is_opened_while_the_table_is_opened(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The user table's open waits for the schema table's open to start: it starts only
    if the two overlap (sequentially it would time out and report False)."""
    schemas_opened = threading.Event()
    overlapped: list[bool] = []
    original = fake_spiral_sdk.FakeClient.keyed_table

    def keyed_table(
        self: Any, project: str, dataset: str, name: str, **kwargs: Any
    ) -> Any:  # pyright: ignore[reportExplicitAny]
        if name == SCHEMA_TABLE:
            schemas_opened.set()
        else:
            overlapped.append(schemas_opened.wait(5))
        return original(self, project, dataset, name, **kwargs)

    monkeypatch.setattr(fake_spiral_sdk.FakeClient, "keyed_table", keyed_table)
    source = _build()
    assert overlapped == [True]
    assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [0, 1, 2]


def test_the_build_leaves_no_thread_running() -> None:
    before = threading.active_count()
    source = _build()
    assert _schema_threads() == []
    assert threading.active_count() == before
    assert source.as_table().num_rows == 3


@pytest.mark.parametrize("failing", ["missing table", "schema table", "both"])
def test_a_failed_build_leaves_no_thread_running(
    monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    before = threading.active_count()
    if failing in ("schema table", "both"):
        _fail_on(
            monkeypatch,
            fake_spiral_sdk.FakeKeyedTable,
            "scan",
            lambda: RuntimeError("schema table down"),
            _is_schema_table_scan,
        )
    name = "missing" if failing in ("missing table", "both") else "t"
    with pytest.raises((ValueError, RuntimeError)):
        SpiralDBTableSource(_PROJECT, name, tag_only_columns=True)
    assert _schema_threads() == []
    assert threading.active_count() == before


def test_a_schema_table_read_error_is_the_sequential_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeKeyedTable,
        "scan",
        lambda: RuntimeError("schema table down"),
        _is_schema_table_scan,
    )
    with pytest.raises(RuntimeError) as built:
        _build()
    _same_error(built.value, _sequential_error())
    assert built.value.__notes__ == [
        f"SpiralDB: could not read the schema table of {_PROJECT}/default"
    ]


def test_an_incomplete_schema_table_is_refused_as_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def incomplete(*args: Any) -> None:  # pyright: ignore[reportExplicitAny]
        raise TableSchemaError("its migration was interrupted")

    monkeypatch.setattr(schema_table_module, "require_complete", incomplete)
    with pytest.raises(TableSchemaError) as built:
        _build()
    _same_error(built.value, _sequential_error())
    assert built.value.table == f"{_PROJECT}/default/t"


def test_when_both_fail_the_table_open_error_is_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sequential order decides: the table's open comes first."""
    opening = RuntimeError("table open failed")
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeClient,
        "keyed_table",
        lambda: opening,
        _is_user_table_open,
    )
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeKeyedTable,
        "scan",
        lambda: RuntimeError("schema table down"),
        _is_schema_table_scan,
    )
    with pytest.raises(RuntimeError) as built:
        _build()
    assert built.value is opening


def test_when_the_table_schema_and_the_schema_table_fail_the_table_schema_error_is_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sequential order decides: the table's schema comes before its row."""
    reading = RuntimeError("table schema failed")
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeKeyedTable,
        "schema",
        lambda: reading,
        _is_user_table_schema,
    )
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeKeyedTable,
        "scan",
        lambda: RuntimeError("schema table down"),
        _is_schema_table_scan,
    )
    with pytest.raises(RuntimeError) as built:
        _build()
    assert built.value is reading
    assert built.value.__notes__ == [
        f"SpiralDB: could not read the schema of {_PROJECT}/default/t"
    ]


def test_a_missing_table_is_reported_as_before_whatever_the_schema_table_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _fail_on(
        monkeypatch,
        fake_spiral_sdk.FakeKeyedTable,
        "scan",
        lambda: RuntimeError("schema table down"),
        _is_schema_table_scan,
    )
    with pytest.raises(ValueError) as built:
        SpiralDBTableSource(_PROJECT, "missing", tag_only_columns=True)
    assert type(built.value) is ValueError
    assert str(built.value) == (
        f"SpiralDB project {_PROJECT!r}, dataset 'default': "
        "Table 'missing' not found in database."
    )


def test_an_unrecorded_table_warns_in_the_caller_thread() -> None:
    """The warning is raised where the row is compared, so a caller's filter applies."""
    schema = pa.schema([_SCHEMA.field("k"), _SCHEMA.field("x")])
    table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
        "default.u", key_schema=pa.schema([_SCHEMA.field("k")])
    )
    table.write(pa.table({"k": [1], "x": [10]}, schema=schema))
    with pytest.warns(UserWarning, match="has no row in its dataset"):
        SpiralDBTableSource(_PROJECT, "u", tag_only_columns=True)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork is POSIX")
def test_a_forked_child_builds_its_own_first_source() -> None:
    """A child forked after a build inherits no worker thread; its own first build
    (a new client, rows read again) overlaps and joins its thread the same way."""
    parent = _build()
    assert _schema_threads() == []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pid = os.fork()
    if pid == 0:  # the child: never returns to pytest
        code = 3
        try:
            inherited = len(_schema_threads())
            child = _build()
            rows = child.as_table().num_rows
            code = 0 if (inherited, len(_schema_threads()), rows) == (0, 0, 3) else 1
        except BaseException:  # noqa: BLE001 - reported by the exit code
            code = 2
        finally:
            os._exit(code)
    status: int | None = None
    for _ in range(3000):
        done, found = os.waitpid(pid, os.WNOHANG)
        if done:
            status = os.waitstatus_to_exitcode(found)
            break
        time.sleep(0.01)
    if status is None:
        os.kill(pid, signal.SIGKILL)
        _ = os.waitpid(pid, 0)
    assert status == 0
    assert parent.as_table().num_rows == 3


@pytest.mark.skipif(sys.platform == "win32", reason="the same rule; POSIX is enough")
def test_concurrent_first_builds_read_the_same_rows() -> None:
    """Builds in several threads at once each join their own worker."""
    built: list[SpiralDBTableSource] = []
    errors: list[BaseException] = []

    def build() -> None:
        try:
            built.append(_build())
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=build) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == [] and len(built) == 6
    assert _schema_threads() == []
    for source in built:
        assert sorted(cast("list[int]", source.as_table()["k"].to_pylist())) == [
            0,
            1,
            2,
        ]
