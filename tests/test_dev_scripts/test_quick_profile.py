"""Behavior checks for the quick selection and distinct test inputs."""

import runpy
from itertools import product
from pathlib import Path

import polars as pl
import pytest

from tests import profiles


def test_quick_arrangements_accept_inputs_with_non_boolean_equality(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use position to choose permutations of expression objects."""
    monkeypatch.setattr(profiles, "_quick", True)
    values = tuple(pl.col(name) for name in ("one", "two", "three", "four"))
    actual = [
        tuple(expr.meta.output_name() for expr in order)
        for order in profiles.arrangements(values)
    ]
    assert actual == [
        ("one", "two", "three", "four"),
        ("four", "three", "two", "one"),
        ("two", "three", "four", "one"),
    ]


def test_pairwise_covers_valid_pairs_and_keeps_required_sentinels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep required higher-order cases and select every valid pair."""
    rows = list(
        product(("null", "duplicate", "unique"), ("sync", "async"), ("memory", "disk"))
    )
    required = ("duplicate", "async", "disk")
    monkeypatch.setattr(profiles, "_quick", True)
    selected = profiles.pairwise(
        rows, axes=lambda row: row, sentinel=lambda row: row == required
    )
    assert required in selected
    assert len(selected) < len(rows)
    for left, right in [(0, 1), (0, 2), (1, 2)]:
        assert {(row[left], row[right]) for row in selected} == {
            (row[left], row[right]) for row in rows
        }
    monkeypatch.setattr(profiles, "_quick", False)
    assert profiles.pairwise(rows, axes=lambda row: row) == rows


def test_mutation_experiment_recognizes_xdist_fail_fast() -> None:
    """xdist reports stop-after-failure as exit 2, which also signals interruption."""
    script = (
        Path(__file__).resolve().parents[2]
        / "docs/dev/scripts/quick_profile/mutation.py"
    )
    classify = runpy.run_path(str(script))["pytest_detected_fault"]
    assert classify(2, "xdist.dsession.Interrupted: stopping after 1 failures")
    assert classify(2, "ERROR collecting tests/test_synthetic.py")
    assert not classify(2, "KeyboardInterrupt")
    assert not classify(4, "pytest: error: unrecognized arguments")
