"""The ITL-1844 store evaluation script reports success only for the expected outcomes."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

_SCRIPT = (
    Path(__file__).parents[2]
    / "docs"
    / "dev"
    / "scripts"
    / "itl_1844_store_evaluation.py"
)


@pytest.fixture(scope="module")
def script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("itl_1844_store_evaluation", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _expected() -> dict[str, dict[str, Any]]:
    return {
        "first run": {"ok": True, "calls_on_store": 6},
        "new row": {"ok": True, "calls_on_store": 1, "delivered_on_store": 1},
        "replay": {"ok": True},
        "save and load": {"ok": True, "store_flag_saved": True},
        "second writer": {"refused": True, "nothing_written": True},
    }


def test_the_expected_outcomes_succeed(script: ModuleType) -> None:
    assert script.succeeded(_expected())


@pytest.mark.parametrize(
    ("scenario", "key", "value"),
    [
        ("first run", "calls_on_store", 5),
        ("new row", "calls_on_store", 7),
        ("new row", "delivered_on_store", 7),
        ("save and load", "store_flag_saved", False),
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
