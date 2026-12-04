"""Exercise the migration tool with synthetic tables and fake clients."""

from __future__ import annotations

import argparse
import importlib.util
import json
import warnings
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import schema_table as st
from orcapod.databases.store_table_names import store_table_name
from orcapod.errors import TableSchemaError
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk as fake

_SCRIPT = Path(__file__).parents[2] / "scripts" / "migrate_spiral_schemas.py"
_DATASETS = ("one", "two")
_TABLES = ("trials", "units")
_WRITTEN = pa.schema(
    [
        pa.field("k", pa.large_string(), False),
        pa.field("j", pa.int32(), False),
        pa.field("v", pa.int64(), False, {"unit": "mV"}),
        pa.field("w", pa.large_string()),
    ],
    metadata={"who": "test"},
)


# Fixtures from the retired keyed writer lease.
SPIRAL_LEASE_KEY_PREFIX = "orcapod_lease_v1_"


def spiral_lease_table_name(generation: int) -> str:
    return f"orcapod_lease_v1_g{generation}"


def _rows(keys: list[str]) -> pa.Table:
    return pa.table(
        {
            "w": [None] * len(keys),
            "v": list(range(len(keys))),
            "j": pa.array([1] * len(keys), pa.int32()),
            "k": keys,
        },
        schema=pa.schema(
            [
                pa.field("w", pa.string()),
                pa.field("v", pa.int64()),
                pa.field("j", pa.int32()),
                pa.field("k", pa.string()),
            ]
        ),
    )


@pytest.fixture()
def tool(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """The script as a module, its client the fake's."""
    spec = importlib.util.spec_from_file_location("migrate_spiral_schemas", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "sdk_client", fake.FakeClient)
    return module


@pytest.fixture()
def project(tmp_path: Path):
    """Two datasets of two tables, with key columns in two orders."""
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        for dataset in _DATASETS:
            for name, keys in zip(_TABLES, (["k", "j"], ["j", "k"])):
                made.create_table(
                    f"{dataset}.{name}",
                    key_schema=[_WRITTEN.field(key) for key in keys],
                ).write(_rows(["a", "b", "c"]))
        yield made


@pytest.fixture()
def args(
    tool: ModuleType, project: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> argparse.Namespace:
    """The arguments of a step, with the plan of ``project`` on disk.

    What each table was read as before is stated by a copy of the project that is
    migrated by the fake.
    """
    described: dict[str, Any] = {}
    root = tmp_path / "before"
    for dataset in _DATASETS:
        tables = []
        for name in _TABLES:
            handle = fake.FakeClient().keyed_table("p", dataset, name)
            found = handle.schema()
            schema = pa.schema(
                [_WRITTEN.field(f.name) for f in found],
                metadata=cast(Any, _WRITTEN.metadata),
            )
            row = st.SchemaRow(
                handle.resource_id,
                name,
                handle.key_columns,
                schema.serialize().to_pybytes(),
                st.FROM_RECORD,
                int(handle.version_id),
            )
            tables.append({"row": row.content()})
        described[dataset] = {"schema_table": None, "tables": tables}
    # The reads the dry run makes, with the schemas in place; then they are taken away.
    for dataset in _DATASETS:
        fake.migrate("p", dict.fromkeys(_TABLES, _WRITTEN), dataset)
        connector = SpiralDBKeyedConnector("p", dataset)
        for table in described[dataset]["tables"]:
            name = table["row"]["table_name"]
            table["source"] = tool.source_values("p", dataset, name)
            table["first_rows"] = tool.first_rows_digest(connector, name)
        project.drop_table(f"{dataset}.{st.SCHEMA_TABLE}")
    plan = {
        "format": tool.PLAN_FORMAT,
        "version": tool.PLAN_VERSION,
        "project": "p",
        "datasets": described,
    }
    root.mkdir()
    path = root / "plan.json"
    path.write_text(tool.canonical(plan))
    return argparse.Namespace(
        project="p",
        dataset=list(_DATASETS),
        plan=str(path),
        digest=tool.plan_digest(plan),
        stop_after=None,
        adopt=None,
    )


def test_write_then_verify(tool: ModuleType, args: argparse.Namespace) -> None:
    tool.write(args)
    tool.verify(args)
    for dataset in _DATASETS:
        for name in _TABLES:
            schema = SpiralDBKeyedConnector("p", dataset).get_arrow_schema(name)
            assert schema.metadata == {b"who": b"test"}
            assert not schema.field("v").nullable
            assert schema.field("v").metadata == {b"unit": b"mV"}


def test_lease_name_recognizers_agree(tool: ModuleType) -> None:
    """The script's reserved-name and lease-key patterns agree with the library's."""
    cases = [
        ("orcapod_lease_v1_g1", True),
        ("orcapod_lease_v1_g10", True),
        ("orcapod_lease_v1_g12345", True),
        ("orcapod_lease_v1_g0", False),
        ("orcapod_lease_v1_g01", False),
        ("orcapod_lease_v1_g", False),
        ("orcapod_lease_v1_g1x", False),
        ("orcapod_lease_v1_g1\n", False),
        ("orcapod_lease_v1_g１２", False),
        ("orcapod_lease_v1_g1２", False),
        ("ORCAPOD_LEASE_V1_G1", False),
        (" orcapod_lease_v1_g1", False),
        ("orcapod_lease_v2_g1", False),
        ("orcapod_lease_v1_", False),
        (store_table_name(("example",), hint_length=96, digest_length=64), False),
    ]
    for name, expected in cases:
        assert (tool.LEASE_TABLE_PATTERN.fullmatch(name) is not None) == expected, repr(
            name
        )
    keys = [
        (f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 32}", True),
        (f"{SPIRAL_LEASE_KEY_PREFIX}{'A' * 32}", False),
        (f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 31}", False),
        (f"{SPIRAL_LEASE_KEY_PREFIX}{'a' * 33}", False),
        ("k", False),
    ]
    for key, expected in keys:
        assert tool.is_lease_generation([(key, pa.large_string())]) == expected, repr(
            key
        )
    lease_key = keys[0][0]
    assert tool.is_lease_generation([(lease_key, pa.string())])
    assert not tool.is_lease_generation([(lease_key, pa.int64())])
    assert not tool.is_lease_generation([(lease_key, pa.large_binary())])
    assert not tool.is_lease_generation(
        [(lease_key, pa.large_string()), ("k", pa.large_string())]
    )


def _legacy_listing(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    reserved: list[tuple[str, str, list[pa.Field[Any]]]],
    schema_tables: tuple[str, ...] = (),
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    """List the planned tables and ``reserved`` (dataset, name, key fields) as the
    pyspiral client would, and return the plan and the reserved tables opened.

    ``schema_tables`` names the datasets whose listing also holds a schema table.

    Each dataset's connector serves its own reserved tables (``lookup_table``), so the
    dry run's own ``table_key_fields`` reads them; every lookup is recorded as a
    ``(dataset, name)`` pair. The dry run's table descriptions are the plan's.
    """
    plan = tool.read_plan(args.plan)
    descriptions = {
        (dataset, table["row"]["table_name"]): table
        for dataset, planned in plan["datasets"].items()
        for table in planned["tables"]
    }
    listed = [
        SimpleNamespace(dataset=dataset, table=name, id=table["row"]["table_id"])
        for (dataset, name), table in descriptions.items()
    ]
    project = fake.FakeClient().project(args.project)
    served: dict[tuple[str, str], list[pa.Field[Any]]] = {}
    for dataset, name, key_fields in reserved:
        made = project.create_keyed_table(dataset, name, pa.schema(key_fields))
        served[dataset, name] = key_fields
        listed.append(SimpleNamespace(dataset=dataset, table=name, id=made.resource_id))
    listed.extend(
        SimpleNamespace(dataset=dataset, table=st.SCHEMA_TABLE, id=f"schemas-{dataset}")
        for dataset in schema_tables
    )
    opened: list[tuple[str, str]] = []

    class LegacyConnector(SpiralDBKeyedConnector):
        """The connector of one dataset, serving that dataset's reserved tables."""

        def lookup_table(self, table_name: str) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]  # a stand-in handle
            key = (self._dataset, table_name)  # pyright: ignore[reportPrivateUsage]  # which dataset this connector reads
            if key not in served:
                return super().lookup_table(table_name)
            opened.append(key)
            fields = served[key]
            return SimpleNamespace(
                key_columns=[field.name for field in fields],
                arrow_schema=lambda: pa.schema(fields),
            )

    legacy = SimpleNamespace(
        authn=SimpleNamespace(token=lambda: None),
        project=lambda _project: SimpleNamespace(list_tables=lambda: listed),
    )
    monkeypatch.setattr(
        tool, "spiral_module", lambda: SimpleNamespace(Spiral=lambda: legacy)
    )
    monkeypatch.setattr(
        tool,
        "describe_table",
        lambda _connector, _project, dataset, name: descriptions[dataset, name],
    )
    monkeypatch.setattr(
        "orcapod.databases.spiraldb_keyed.connector.SpiralDBKeyedConnector",
        LegacyConnector,
    )
    return plan, opened


def _key(name: str, arrow_type: pa.DataType | None = None) -> list[pa.Field[Any]]:
    """Return the key fields of a table with one key column (a large string)."""
    return [pa.field(name, arrow_type or pa.large_string(), False)]


def _lease_key(n: int, arrow_type: pa.DataType | None = None) -> list[pa.Field[Any]]:
    """Return the key fields of a writer lease generation with a synthetic token."""
    return _key(f"{SPIRAL_LEASE_KEY_PREFIX}{n:032x}", arrow_type)


@pytest.mark.parametrize("keyed_available", [True, False], ids=["keyed", "pre-rename"])
def test_dry_run_loads_the_connector_for_the_installed_version(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    keyed_available: bool,
) -> None:
    """Both connector module layouts support the same synthetic dry run."""
    dataset = args.dataset[0]
    lease = spiral_lease_table_name(1)
    plan, opened = _legacy_listing(
        tool, args, monkeypatch, [(dataset, lease, _lease_key(1))]
    )
    keyed = "orcapod.databases.spiraldb_keyed.connector"
    previous = "orcapod.databases.spiraldb_connector"
    load = importlib.import_module
    constructor = load(keyed).SpiralDBKeyedConnector
    imported: list[str] = []

    def load_connector(name: str) -> Any:
        imported.append(name)
        if not keyed_available:
            if name == keyed:
                raise ModuleNotFoundError(name="orcapod.databases.spiraldb_keyed")
            if name == previous:
                return SimpleNamespace(SpiralDBConnector=constructor)
        return load(name)

    monkeypatch.setattr(
        tool, "importlib", SimpleNamespace(import_module=load_connector)
    )
    tool.dry_run(args)

    assert imported == ([keyed] if keyed_available else [keyed, previous])
    assert opened == [(dataset, lease)]
    assert tool.read_plan(args.plan) == plan


def test_dry_run_and_write_skip_lease_generations(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Writer lease generations (lease-signature keys of a string type, either width)
    in selected datasets are skipped and reported; the plan, the write and the verify
    are unchanged. Each generation is read through its own dataset's connector: one
    generation name is in both datasets."""
    first, second = args.dataset[:2]
    plan, opened = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [
            (first, spiral_lease_table_name(2), _lease_key(2)),
            (second, spiral_lease_table_name(1), _lease_key(3, pa.string())),
            (first, spiral_lease_table_name(1), _lease_key(1)),
        ],
    )
    tool.dry_run(args)
    assert tool.read_plan(args.plan) == plan
    assert sorted(opened) == sorted(
        [
            (first, spiral_lease_table_name(1)),
            (first, spiral_lease_table_name(2)),
            (second, spiral_lease_table_name(1)),
        ]
    )
    printed = capsys.readouterr().out
    assert "skipped 2 writer lease generation(s)" in printed
    assert "skipped 1 writer lease generation(s)" in printed
    tool.write(args)
    tool.verify(args)


def test_dry_run_refuses_a_reserved_name_table_without_a_lease_key(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A table under a reserved name whose key is not a lease signature, in a selected
    dataset, refuses the dry run, naming every such table, and no plan is written;
    one in a dataset that is not selected is neither opened nor reported."""
    first, second = args.dataset[:2]
    before = Path(args.plan).read_text()
    _, opened = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [
            (second, spiral_lease_table_name(3), _key("k")),
            (first, spiral_lease_table_name(1), _lease_key(1)),
            (first, spiral_lease_table_name(2), _key("k") + _key("j")),
            ("unselected", spiral_lease_table_name(4), _key("k")),
        ],
    )
    with pytest.raises(tool.MigrationError, match="Rename them") as refused:
        tool.dry_run(args)
    message = str(refused.value)
    assert "run the dry run again" not in message
    assert "ITL-1860" not in message
    assert f"{args.project}/{first}/{spiral_lease_table_name(2)}" in message
    assert f"{args.project}/{second}/{spiral_lease_table_name(3)}" in message
    assert spiral_lease_table_name(1) not in message
    assert ("unselected", spiral_lease_table_name(4)) not in opened
    assert spiral_lease_table_name(4) not in message
    assert Path(args.plan).read_text() == before


def test_dry_run_refuses_a_lease_shaped_key_of_another_type(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reserved-name table whose one key has the lease signature but is not a
    string is not a lease generation: the dry run refuses it, to be renamed."""
    first = args.dataset[0]
    before = Path(args.plan).read_text()
    _ = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [(first, spiral_lease_table_name(1), _lease_key(1, pa.int64()))],
    )
    with pytest.raises(tool.MigrationError, match="Rename them") as refused:
        tool.dry_run(args)
    assert f"{args.project}/{first}/{spiral_lease_table_name(1)}" in str(refused.value)
    assert Path(args.plan).read_text() == before


def test_a_dataset_holding_only_a_reserved_name_table_is_told_to_rename_it(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A selected dataset whose only listed table is a reserved name that is not a
    lease generation gets the rename guidance, not "no table"; a selected dataset
    with only lease generations, or nothing listed, still gets "no table"."""
    args.dataset = [*args.dataset, "reserved-only"]
    _ = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [("reserved-only", spiral_lease_table_name(1), _key("k"))],
    )
    with pytest.raises(tool.MigrationError, match="Rename them") as refused:
        tool.dry_run(args)
    assert f"{args.project}/reserved-only/{spiral_lease_table_name(1)}" in str(
        refused.value
    )


@pytest.mark.parametrize("listed", ["only a lease generation", "nothing"])
def test_a_dataset_without_an_ordinary_table_has_no_table(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    listed: str,
) -> None:
    """A selected dataset with no ordinary table, after the reserved names are
    checked, is refused with "no table"."""
    args.dataset = [*args.dataset, "empty"]
    _ = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [("empty", spiral_lease_table_name(1), _lease_key(1))]
        if listed == "only a lease generation"
        else [],
    )
    with pytest.raises(
        tool.MigrationError, match=r"no table in dataset\(s\) \['empty'\]"
    ):
        tool.dry_run(args)


def test_the_dry_run_reads_raise_no_keyed_table_deprecation(
    tool: ModuleType, project: Any
) -> None:
    """The dry run's reads of each table go through the connector, which ignores the
    SDK's keyed-table deprecation for its own opens, after an earlier open too."""
    fake.migrate("p", dict.fromkeys(_TABLES, _WRITTEN), "one")
    connector = SpiralDBKeyedConnector("p", "one")
    _ = connector.lookup_table("trials")  # an earlier open, before the error filter
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        for name in _TABLES:
            described = tool.describe_table(connector, "p", "one", name)
            assert described["row"]["table_name"] == name


def test_the_write_and_verify_raise_no_keyed_table_deprecation(
    tool: ModuleType, args: argparse.Namespace
) -> None:
    """The write opens each planned table and creates each schema table through the
    connector's helpers, never the SDK directly, so neither warns."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        tool.write(args)
        tool.verify(args)


@pytest.mark.parametrize("stop_after", [1, 2, 3, 4])
def test_an_interrupted_write_is_refused_by_reads_and_resumed(
    tool: ModuleType, args: argparse.Namespace, stop_after: int
) -> None:
    args.stop_after = stop_after
    with pytest.raises(tool.MigrationError, match="stopped as asked"):
        tool.write(args)
    unfinished = _DATASETS[(stop_after - 1) // len(_TABLES)]
    with pytest.raises(TableSchemaError, match="interrupted"):
        SpiralDBTableSource("p", "units", dataset=unfinished)
    args.stop_after = None
    tool.write(args)
    tool.verify(args)
    tool.write(args)  # nothing left to do
    tool.verify(args)


def test_a_wrong_digest_or_scope_writes_nothing(
    tool: ModuleType, args: argparse.Namespace
) -> None:
    for change in (
        {"digest": "0" * 64},
        {"project": "q"},
        {"dataset": ["one"]},
        {"dataset": ["one", "two", "three"]},
    ):
        with pytest.raises(tool.MigrationError):
            tool.write(argparse.Namespace(**{**vars(args), **change}))
    for dataset in _DATASETS:
        with pytest.raises(fake.SpiralError):
            fake.FakeClient().keyed_table("p", dataset, st.SCHEMA_TABLE)


def _write_rows(project: Any) -> None:
    project.table("two.units").write(_rows(["z"]))


def _add_table(project: Any) -> None:
    project.create_table("two.new", key_schema=[("k", pa.string())]).write(
        pa.table({"k": ["a"], "v": [1]})
    )


def _add_lease_lookalike(project: Any) -> None:
    name = spiral_lease_table_name(1)
    project.create_table(f"two.{name}", key_schema=[("k", pa.string())]).write(
        pa.table({"k": ["a"], "v": [1]})
    )


def _drop_table(project: Any) -> None:
    project.drop_table("two.units")


def _recreate_table(project: Any) -> None:
    project.drop_table("two.units")
    project.create_table(
        "two.units", key_schema=[_WRITTEN.field("j"), _WRITTEN.field("k")]
    ).write(_rows(["a", "b", "c"]))


_DRIFTS: dict[str, Callable[[Any], None]] = {
    "rows written": _write_rows,
    "table added": _add_table,
    "lease lookalike added": _add_lease_lookalike,
    "table dropped": _drop_table,
    "table created again": _recreate_table,
}


@pytest.mark.parametrize("drift", sorted(_DRIFTS))
def test_a_change_since_the_dry_run_writes_nothing(
    tool: ModuleType, args: argparse.Namespace, project: Any, drift: str
) -> None:
    """Review findings B10 and 28b9ea8f: the refusal names the table, no KeyError."""
    _DRIFTS[drift](project)
    with pytest.raises(tool.MigrationError, match="two"):
        tool.write(args)
    for dataset in _DATASETS:
        with pytest.raises(fake.SpiralError):
            fake.FakeClient().keyed_table("p", dataset, st.SCHEMA_TABLE)


@pytest.mark.parametrize("drift", sorted(_DRIFTS))
@pytest.mark.parametrize("when", ["before the marker", "after the marker"])
def test_a_change_during_the_write_leaves_no_valid_marker(
    tool: ModuleType,
    args: argparse.Namespace,
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    drift: str,
    when: str,
) -> None:
    """Review finding B10. The change comes as the last row of dataset ``two``, or its
    marker, is written."""
    original = fake.FakeKeyedTable.append
    last = st.MARKER_KEY if when == "after the marker" else None

    def append(self: Any, data: pa.Table) -> Any:
        done = original(self, data)
        (row,) = data.to_pylist()
        is_last = (
            row["table_id"] == st.MARKER_KEY
            if last
            else row["table_name"] == _TABLES[-1]
        )
        if self._table["dataset"] == "two" and is_last:
            monkeypatch.setattr(fake.FakeKeyedTable, "append", original)
            _DRIFTS[drift](project)
        return done

    monkeypatch.setattr(fake.FakeKeyedTable, "append", append)
    with pytest.raises(tool.MigrationError) as raised:
        tool.write(args)
    assert ("withdrawn" in str(raised.value)) == (when == "after the marker")
    with pytest.raises(TableSchemaError):
        SpiralDBTableSource("p", "trials", dataset="two")
    tool_error = (tool.MigrationError, TableSchemaError)
    with pytest.raises(tool_error):
        tool.verify(args)


@pytest.mark.parametrize("error", [RuntimeError("network"), KeyboardInterrupt()])
def test_any_failure_after_the_marker_withdraws_it_and_is_resumed(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
) -> None:
    original = tool.require_unchanged
    calls = []

    def fail_after_marker(*given: Any) -> None:
        calls.append(given)
        # 1 and 2: before anything, per dataset; 3: before the first marker; 4: after.
        if len(calls) == 4:
            raise error
        original(*given)

    monkeypatch.setattr(tool, "require_unchanged", fail_after_marker)
    with pytest.raises(tool.MigrationError, match="withdrawn"):
        tool.write(args)
    with pytest.raises(TableSchemaError, match="does not fit"):
        SpiralDBTableSource("p", "trials", dataset="one")
    monkeypatch.setattr(tool, "require_unchanged", original)
    tool.write(args)
    tool.verify(args)


def test_verify_finds_what_changed_after_it(
    tool: ModuleType, args: argparse.Namespace, project: Any
) -> None:
    tool.write(args)
    _write_rows(project)
    with pytest.raises(tool.MigrationError, match="written since"):
        tool.verify(args)


@pytest.mark.parametrize(
    "part", ["source_id", "content_hash", "pipeline_hash", "tag_schema", "data_schema"]
)
def test_verify_compares_every_identity(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    part: str,
) -> None:
    tool.write(args)
    original = tool.source_values

    def changed(project: str, dataset: str, name: str) -> dict[str, Any]:
        values = original(project, dataset, name)
        return {**values, part: "another"} if name == "units" else values

    monkeypatch.setattr(tool, "source_values", changed)
    with pytest.raises(tool.MigrationError, match=f"units: {part}") as raised:
        tool.verify(args)
    assert "trials" not in str(raised.value)
    assert "first" not in str(raised.value)


def test_verify_compares_the_first_rows(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tool.write(args)
    monkeypatch.setattr(tool, "first_rows_digest", lambda connector, name: "another")
    with pytest.raises(tool.MigrationError, match="its first 20 rows"):
        tool.verify(args)


@pytest.mark.parametrize("when", ["before the creation", "after it", "at the note"])
def test_a_stop_while_the_schema_table_is_created_is_resumed(
    tool: ModuleType,
    args: argparse.Namespace,
    monkeypatch: pytest.MonkeyPatch,
    when: str,
) -> None:
    create = fake.FakeProject.create_keyed_table
    note = tool.write_note

    def stopping(self: Any, *given: Any, **options: Any) -> Any:
        if when == "before the creation":
            raise RuntimeError("stopped")
        made = create(self, *given, **options)
        if when == "after it":
            raise RuntimeError("stopped")
        return made

    def failing(given: Any, dataset: str, value: str) -> None:
        if when == "at the note" and value != tool.CREATING:
            raise OSError("disk full")
        note(given, dataset, value)

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", stopping)
    monkeypatch.setattr(tool, "write_note", failing)
    with pytest.raises((RuntimeError, OSError)):
        tool.write(args)
    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", create)
    monkeypatch.setattr(tool, "write_note", note)
    if when != "before the creation":
        # An empty table of that name may be anyone's: a person names it.
        table = fake.FakeClient().keyed_table("p", "one", st.SCHEMA_TABLE)
        for adopt in (None, "table_other"):
            args.adopt = adopt
            with pytest.raises(tool.MigrationError, match=table.resource_id):
                tool.write(args)
        args.adopt = table.resource_id
    tool.write(args)
    tool.verify(args)


def test_a_table_made_after_a_stop_before_the_creation_is_not_adopted(
    tool: ModuleType, args: argparse.Namespace
) -> None:
    tool.write_note(args, "one", tool.CREATING)
    other = fake.FakeClient().project("p")
    made = other.create_keyed_table("one", st.SCHEMA_TABLE, st.KEY_SCHEMA)
    with pytest.raises(tool.MigrationError, match="nobody else"):
        tool.write(args)
    assert fake.FakeClient().keyed_table_by_id(made.resource_id).version_id == "0"


def test_a_table_another_program_creates_first_is_never_adopted(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The exclusive create is refused (409): no retry takes the other's empty table,
    which looks exactly like one of ours."""
    create = fake.FakeProject.create_keyed_table
    calls = []

    def second(self: Any, *given: Any, **options: Any) -> Any:
        calls.append(options)
        if len(calls) == 1:
            create(self, *given, exist_ok=True)  # the other program is first
        return create(self, *given, **options)

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", second)
    with pytest.raises(tool.MigrationError, match="another program created"):
        tool.write(args)
    for _ in range(2):
        with pytest.raises(tool.MigrationError, match="not created by this plan"):
            tool.write(args)
    table = fake.FakeClient().keyed_table("p", "one", st.SCHEMA_TABLE)
    assert table.version_id == "0"  # nothing was written to it
    assert len(calls) == 1


def test_a_noted_creation_does_not_adopt_a_table_that_holds_rows(
    tool: ModuleType, args: argparse.Namespace
) -> None:
    fake.migrate("p", {}, "one")
    tool.write_note(args, "one", tool.CREATING)
    with pytest.raises(tool.MigrationError, match="not created by this plan"):
        tool.write(args)


def test_a_schema_table_of_another_hand_is_refused(
    tool: ModuleType, args: argparse.Namespace, project: Any
) -> None:
    """Review finding B12: only a schema table this plan's write created is continued."""
    fake.migrate("p", {}, "two")
    with pytest.raises(tool.MigrationError, match="not created by this plan"):
        tool.write(args)
    with pytest.raises(fake.SpiralError):
        fake.FakeClient().keyed_table("p", "one", st.SCHEMA_TABLE)


def test_a_schema_table_seen_by_the_dry_run_is_refused(
    tool: ModuleType, args: argparse.Namespace
) -> None:
    plan = json.loads(Path(args.plan).read_text())
    plan["datasets"]["two"]["schema_table"] = "table_x"
    Path(args.plan).write_text(tool.canonical(plan))
    args.digest = tool.plan_digest(plan)
    with pytest.raises(tool.MigrationError, match="existed at the dry run"):
        tool.write(args)


def test_no_sign_in_stops_every_step(
    tool: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("SPIRAL_TOKEN", "SPIRAL_WORKLOAD_ID", "SPIRAL_CLIENT_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SPIRAL_AUTH_FILE", str(tmp_path / "none.json"))
    with pytest.raises(tool.MigrationError, match="sign-in"):
        tool.require_credentials()


def test_the_principal_is_named_and_the_token_is_not(tool: ModuleType) -> None:
    import base64

    body = base64.urlsafe_b64encode(b'{"sub": "work_1"}').decode().rstrip("=")
    assert tool.principal_of(f"head.{body}.secret") == "work_1"


def test_dry_run_refusal_names_the_existing_schema_row_limitation(
    tool: ModuleType, args: argparse.Namespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When a dataset with a colliding table already has a schema table, the refusal
    says that a rename does not update a row it holds (ITL-1860), naming only that
    dataset."""
    first, second = args.dataset[:2]
    _ = _legacy_listing(
        tool,
        args,
        monkeypatch,
        [
            (first, spiral_lease_table_name(1), _key("k")),
            (second, spiral_lease_table_name(2), _key("k")),
        ],
        schema_tables=(second,),
    )
    with pytest.raises(tool.MigrationError, match="ITL-1860") as refused:
        tool.dry_run(args)
    message = str(refused.value)
    assert "Rename them before migrating" in message
    assert f"Dataset(s) {[second]!r} already have {st.SCHEMA_TABLE}" in message
