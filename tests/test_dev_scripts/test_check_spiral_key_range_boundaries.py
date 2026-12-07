"""Local checks for the keyed range verification script."""

from __future__ import annotations

import builtins
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

_SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "docs/dev/scripts/check_spiral_key_range_boundaries.py"
)


def test_checker_import_does_not_require_spiral(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_import = builtins.__import__

    def without_spiral(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "spiral":
            raise ModuleNotFoundError("spiral is not installed", name=name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_spiral)
    assert callable(run_path(str(_SCRIPT))["_compare"])


@pytest.mark.parametrize(
    ("actual_keys", "matches"),
    [([1, 2], True), ([2, 1], False), ([1, 3], False)],
    ids=["same-keys-with-nan", "reordered-keys", "different-keys"],
)
def test_checker_compares_ordered_keys_with_nan_payloads(
    monkeypatch: pytest.MonkeyPatch, actual_keys: list[int], matches: bool
) -> None:
    def rows(keys: list[int]) -> pa.Table:
        return pa.table({"key": keys, "payload": [float("nan")] * len(keys)})

    def scan(**kwargs: object) -> SimpleNamespace:
        keys = actual_keys if "key_ranges" in kwargs else [1, 2]
        return SimpleNamespace(to_reader=lambda: rows(keys).to_reader())

    table = SimpleNamespace(key_columns=("key",), scan=scan)
    restricted = SimpleNamespace(as_table=lambda: rows([1, 2]))
    restricted.head = lambda count: restricted
    source = SimpleNamespace(where=lambda condition: restricted)
    script = run_path(str(_SCRIPT))
    compare = script["_compare"]
    monkeypatch.setitem(compare.__globals__, "_sdk_arguments", lambda *_: (None, None))

    assert compare(table, source, script["Case"]("closed", (1,))) is matches
