"""Selection and reporting for the full and quick pytest profiles."""

from collections import defaultdict
from collections.abc import Callable, Hashable, Iterable, Sequence
from itertools import combinations, permutations
from pathlib import Path
from typing import TypeVar

import pytest

from tests.quick_inventory import (
    QUICK_FILES,
    QUICK_FUNCTIONS,
    SCHEMA_CONFIGURATION_STEPS,
    SHARED_GRIDS,
)

T = TypeVar("T")
_quick = False


def is_quick() -> bool:
    """Return whether this pytest process is collecting the quick profile."""
    return _quick


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register repository-wide profile options."""
    parser.addoption(
        "--test-profile",
        choices=("full", "quick"),
        default="full",
        help="Run all selected tests (default) or the quick behavior inventory.",
    )
    parser.addoption(
        "--profile-metrics",
        metavar="PATH",
        help="Write collection and individual test phase timings to JSON.",
    )
    parser.addoption(
        "--locked-hash-contract",
        action="store_true",
        help="Require every golden entry to be collected and every hash contract test to run.",
    )


def pytest_configure(config: pytest.Config) -> None:
    """Configure property generation before test modules are imported."""
    global _quick
    _quick = config.getoption("--test-profile") == "quick"
    if _quick:
        from hypothesis import settings

        settings.register_profile(
            "orcapod-quick", max_examples=10, derandomize=True, print_blob=True
        )
        settings.load_profile("orcapod-quick")
    metrics_path = config.getoption("--profile-metrics")
    if isinstance(metrics_path, str):
        from tests.profile_metrics import ProfileMetrics

        config.pluginmanager.register(ProfileMetrics(config, metrics_path))
    if config.getoption("--locked-hash-contract"):
        from tests.locked_hash_contract import LockedHashContract

        config.pluginmanager.register(LockedHashContract(config))


def property_budget(full: int, quick: int) -> int:
    """Return the explicit example budget for a profiled property."""
    return quick if is_quick() else full


def arrangements(values: Sequence[T]) -> Iterable[tuple[T, ...]]:
    """Keep declared, reverse and rotation sentinels in quick mode."""
    if not is_quick():
        return permutations(values)
    indices = tuple(range(len(values)))
    orders = dict.fromkeys((indices, indices[::-1], indices[1:] + indices[:1]))
    return tuple(tuple(values[index] for index in order) for order in orders)


def pairwise(
    rows: Sequence[T],
    *,
    axes: Callable[[T], tuple[Hashable, ...]],
    sentinel: Callable[[T], bool] = lambda row: False,
) -> Sequence[T]:
    """Cover valid pairs of named-axis values, preferring sentinels then inventory order.

    Return rows in their original order so existing parameter IDs keep their order.
    Callers supply a deterministically ordered inventory, including only valid rows.
    """
    if not is_quick() or not rows:
        return rows
    pairs = [set(combinations(enumerate(axes(row)), 2)) for row in rows]
    uncovered = set().union(*pairs)
    selected = {index for index, row in enumerate(rows) if sentinel(row)}
    for index in selected:
        uncovered.difference_update(pairs[index])
    while uncovered:
        index = max(range(len(rows)), key=lambda index: len(pairs[index] & uncovered))
        selected.add(index)
        uncovered.difference_update(pairs[index])
    return [row for index, row in enumerate(rows) if index in selected]


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    """Avoid importing main-suite files outside the reviewed inventory."""
    if (
        not is_quick()
        or not collection_path.name.startswith("test_")
        or collection_path.suffix != ".py"
    ):
        return None
    path = collection_path.relative_to(config.rootpath).as_posix()
    if not path.startswith("tests/"):
        return None
    return True if not _in_inventory(path) else None


def _in_inventory(path: str) -> bool:
    return path in QUICK_FILES or path in QUICK_FUNCTIONS


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Mark quick items and filter full-only cases, including explicitly named files."""
    if not is_quick():
        return
    kept: list[pytest.Item] = []
    deselected: list[pytest.Item] = []
    grids: dict[tuple[str, str], list[pytest.Function]] = defaultdict(list)
    for item in items:
        path = item.path.relative_to(config.rootpath).as_posix()
        if path.startswith("tests/") and (
            not _in_inventory(path)
            or item.get_closest_marker("full_only") is not None
            or (
                path in QUICK_FUNCTIONS
                and (
                    not isinstance(item, pytest.Function)
                    or item.originalname not in QUICK_FUNCTIONS[path]
                )
            )
        ):
            deselected.append(item)
        else:
            kept.append(item)
            if (
                path in SHARED_GRIDS
                and isinstance(item, pytest.Function)
                and hasattr(item, "callspec")
            ):
                grids[path, item.nodeid.partition("[")[0]].append(item)
    for (path, _), grid in grids.items():
        axes = tuple(
            axis for axis in SHARED_GRIDS[path] if axis in grid[0].callspec.params
        )
        if len(axes) < 3:
            continue
        if {"step", "config"} <= set(axes):
            grid, excluded = _schema_configuration_cases(grid)
            deselected.extend(excluded)
        selected = set(
            pairwise(
                grid,
                axes=lambda item: tuple(item.callspec.params[axis] for axis in axes),
                sentinel=lambda item: (
                    item.callspec.params.get("step") in {"join", "batch", "group_by"}
                    and item.callspec.params.get("config") == "all_info"
                ),
            )
        )
        deselected.extend(item for item in grid if item not in selected)
    removed = set(deselected)
    items[:] = [item for item in kept if item not in removed]
    for item in items:
        item.add_marker(pytest.mark.quick)
    config.hook.pytest_deselected(items=deselected)


def _schema_configuration_cases(
    grid: list[pytest.Function],
) -> tuple[list[pytest.Function], list[pytest.Function]]:
    """Keep each step's default and all-info paths and all flags on key steps."""
    selected: list[pytest.Function] = []
    excluded: list[pytest.Function] = []
    for item in grid:
        params = item.callspec.params
        if params["step"] in SCHEMA_CONFIGURATION_STEPS or params["config"] in {
            "default",
            "all_info",
        }:
            selected.append(item)
        else:
            excluded.append(item)
    return selected, excluded


def pytest_report_header(config: pytest.Config) -> str:
    """Show the selected profile even when collection fails."""
    return f"Orcapod test profile: {config.getoption('--test-profile')}"
