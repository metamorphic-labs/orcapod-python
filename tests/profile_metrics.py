"""Record pytest collection and per-case phase times beside the JUnit report."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from time import perf_counter

import pytest


class ProfileMetrics:
    """Collect phase durations on the controller for serial and xdist runs."""

    def __init__(self, config: pytest.Config, output: str) -> None:
        self.config = config
        self.output = Path(output)
        self.started = perf_counter()
        self.collection_seconds = 0.0
        self.selected = 0
        self.deselected = 0
        self.phases: dict[str, dict[str, float]] = defaultdict(dict)

    def pytest_deselected(self, items: list[pytest.Item]) -> None:
        """Count only deselections after collection and parameter generation."""
        self.deselected += len(items)

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        """Record collection totals in a serial run or inside each worker."""
        self.collection_seconds = perf_counter() - self.started
        self.selected = len(session.items)

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_node_collection_finished(self, ids: list[str]) -> None:
        """Measure collection wall time through the last worker's collection."""
        self.collection_seconds = perf_counter() - self.started
        self.selected = len(ids)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Save setup, call and teardown separately, including aborted tests."""
        if report.when is not None and not hasattr(self.config, "workerinput"):
            self.phases[report.nodeid][report.when] = report.duration

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        """Save measurements or transfer worker deselection counts."""
        workeroutput = getattr(self.config, "workeroutput", None)
        if workeroutput is not None:
            workeroutput["profile_deselected"] = self.deselected
            return
        self.output.write_text(
            json.dumps(
                {
                    "profile": self.config.getoption("--test-profile"),
                    "collection_seconds": self.collection_seconds,
                    "selected": self.selected,
                    "post_collection_deselected": self.deselected,
                    "seconds_by_phase": self.phases,
                }
            )
            + "\n"
        )

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node: object) -> None:
        """Use the common deselection count reported by xdist workers."""
        workeroutput = getattr(node, "workeroutput", {})
        self.deselected = workeroutput.get("profile_deselected", self.deselected)
