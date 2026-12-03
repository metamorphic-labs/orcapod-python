"""The ITL-1844 database evaluation script reports success only for the expected outcomes."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pyarrow as pa
import pytest

_SCRIPT = (
    Path(__file__).parents[2]
    / "docs"
    / "dev"
    / "scripts"
    / "itl_1844_database_evaluation.py"
)


@pytest.fixture(scope="module")
def script() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "itl_1844_database_evaluation", _SCRIPT
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _expected() -> dict[str, dict[str, Any]]:
    return {
        "first run": {"ok": True, "calls_on_spiral": 6},
        "new row": {"ok": True, "calls_on_spiral": 1, "delivered_on_spiral": 1},
        "replay": {"ok": True},
        "separate results": {"ok": True},
        "save and load": {"ok": True, "writable_flag_saved": True, "load_only_rows": 7},
        "second writer": {"refused": True, "nothing_written": True},
    }


def test_the_expected_outcomes_succeed(script: ModuleType) -> None:
    assert script.succeeded(_expected())


@pytest.mark.parametrize(
    ("scenario", "key", "value"),
    [
        ("first run", "calls_on_spiral", 5),
        ("new row", "calls_on_spiral", 7),
        ("new row", "delivered_on_spiral", 7),
        ("save and load", "writable_flag_saved", False),
        ("save and load", "load_only_rows", 0),
        ("separate results", "ok", False),
        ("second writer", "refused", False),
        ("second writer", "nothing_written", False),
        ("replay", "ok", False),
    ],
)
def test_a_wrong_recorded_outcome_fails(
    script: ModuleType, scenario: str, key: str, value: object
) -> None:
    """Tables that match Delta do not make up for a wrong count or flag."""
    scenarios = _expected()
    scenarios[scenario][key] = value
    assert not script.succeeded(scenarios)


@pytest.mark.parametrize(
    ("rows_read", "load_only_rows", "ok"),
    [
        ({"combine": 7, "select": 7}, 7, True),
        ({"combine": 7, "select": 7}, 0, False),
        ({"combine": 7, "select": 6}, 7, False),
    ],
)
def test_the_save_and_load_scenario_checks_the_load_only_rows(
    script: ModuleType, rows_read: dict[str, int], load_only_rows: int, ok: bool
) -> None:
    """The scenario's own ok needs the load-only run's seven rows too, not only the
    rows read back."""
    outcome = script.save_and_load_outcome(True, rows_read, load_only_rows)
    assert outcome["ok"] is ok
    assert outcome["load_only_rows"] == load_only_rows


def test_a_column_of_another_arrow_type_is_not_comparable_equal(
    script: ModuleType,
) -> None:
    """Values that print alike but differ in Arrow type (int32 against int64) or in
    native type (the text "1" against the integer 1) do not compare equal."""
    as_int64 = pa.table({"trial": pa.array([1, 2], pa.int64())})
    assert script.same_table(
        as_int64, pa.table({"trial": pa.array([2, 1], pa.int64())})
    )
    assert not script.same_table(
        as_int64, pa.table({"trial": pa.array([1, 2], pa.int32())})
    )
    assert not script.same_table(
        pa.table({"v": pa.array(["1"], pa.large_string())}),
        pa.table({"v": pa.array([1], pa.int64())}),
    )


class _Listing:
    def __init__(self, tables: dict[tuple[str, ...], pa.Table]) -> None:
        self.tables = tables

    def list_table_paths(self, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
        return [p for p in self.tables if p[: len(prefix)] == prefix]

    def get_all_records(self, path: tuple[str, ...]) -> pa.Table | None:
        return self.tables.get(path)


def test_separate_results_are_compared_table_by_table(script: ModuleType) -> None:
    """Each SpiralDB result table (under ``<name>/results``) is compared with the same
    path in the result database, and every other table with Delta: a wrong row in one
    result table fails the scenario even when the table count matches."""
    one = pa.table({"v": pa.array([1], pa.int64())})
    other = pa.table({"v": pa.array([2], pa.int64())})
    delta = _Listing({("j", "pdb_v2"): one})
    results = _Listing({("f", "rdb_v1"): one})
    right = _Listing({("j", "pdb_v2"): one, ("j", "results", "f", "rdb_v1"): one})
    wrong = _Listing({("j", "pdb_v2"): one, ("j", "results", "f", "rdb_v1"): other})
    expected = script.separate_results_expected("j", delta, results)
    assert script.compare_paths(right, expected, ("j",))["ok"]
    assert not script.compare_paths(wrong, expected, ("j",))["ok"]


def test_a_failing_inventory_still_prints_the_report(
    script: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With the service down (every inventory raises after a scenario failed), the
    JSON report is printed with the scenario's error and the inventory errors apart."""

    def down(*args: object) -> list[dict[str, str]]:
        raise ConnectionError("service down")

    def failing(*args: object) -> None:
        raise ConnectionError("scenario failed")

    monkeypatch.setattr(script, "lease_tables", down)
    monkeypatch.setattr(script, "database_tables", down)
    monkeypatch.setattr(script, "evaluate", failing)
    monkeypatch.setattr(sys, "argv", ["itl_1844_database_evaluation.py", "fake"])
    assert script.main() == 1
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is False
    assert report["error"] == "ConnectionError: scenario failed"
    assert set(report["inventory_errors"]) == {
        "lease tables before",
        "database tables",
        "lease tables after",
    }
