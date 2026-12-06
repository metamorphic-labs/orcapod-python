"""Require complete golden and hash-label execution in locked environments."""

import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest
from _pytest.terminal import TerminalReporter

if TYPE_CHECKING:
    from xdist.workermanage import WorkerController

HASH_DIRECTORY = "tests/test_hashing/golden/"
HASH_FILES = frozenset(
    {
        "tests/test_hashing/test_hash_label_rule.py",
        "tests/test_hashing/test_labelled_hash.py",
        "tests/test_hashing/test_type_annotation_golden.py",
        "tests/test_check_golden_tags.py",
    }
)


def _contract_item(nodeid: str) -> bool:
    path = nodeid.partition("::")[0]
    return path.startswith(HASH_DIRECTORY) or path in HASH_FILES


# Collect the whole files without the caller's selectors or the locked guard itself.
COLLECT_CONTRACT = """
import json
import sys

import pytest


class RecordContract:
    def pytest_collection_finish(self, session):
        print("LOCKED_CONTRACT_IDS=" + json.dumps([item.nodeid for item in session.items]))


raise SystemExit(pytest.main(
    ["--collect-only", "-q", "-p", "no:xdist", "-o", "addopts=", *sys.argv[1:]],
    plugins=[RecordContract()],
))
"""


def _complete_contract_ids(root: Path, files: set[str]) -> set[str]:
    """Collect the canonical item IDs from all contract files without selectors."""
    result = subprocess.run(
        [sys.executable, "-c", COLLECT_CONTRACT, *sorted(files)],
        cwd=root,
        env={**os.environ, "PYTEST_ADDOPTS": ""},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode != 0:
        raise pytest.UsageError(
            "Could not collect the complete locked hash contract:\n"
            + result.stdout
            + result.stderr
        )
    prefix = "LOCKED_CONTRACT_IDS="
    for line in result.stdout.splitlines():
        if line.startswith(prefix):
            return set(cast(list[str], json.loads(line.removeprefix(prefix))))
    raise pytest.UsageError("The complete locked hash collection reported no item IDs.")


class LockedHashContract:
    """Validate each collection and check runtime reports on the controller."""

    def __init__(self, config: pytest.Config) -> None:
        self.config = config
        self.unexecuted: set[str] = set()
        self.deselected: set[str] = set()
        self.complete_ids: set[str] | None = None
        self.contract_files = set(HASH_FILES) | {
            path.relative_to(config.rootpath).as_posix()
            for path in (config.rootpath / HASH_DIRECTORY).rglob("test_*.py")
        }

    def _expected_ids(self) -> set[str]:
        """Collect once on the controller and reuse its inventory in each worker."""
        if self.complete_ids is None:
            workerinput = getattr(self.config, "workerinput", {})
            if "locked_hash_contract_ids" in workerinput:
                self.complete_ids = set(workerinput["locked_hash_contract_ids"])
            else:
                self.complete_ids = _complete_contract_ids(
                    self.config.rootpath, self.contract_files
                )
        return self.complete_ids

    @pytest.hookimpl(optionalhook=True)
    def pytest_configure_node(self, node: "WorkerController") -> None:
        """Send the unfiltered collection to xdist workers."""
        node.workerinput["locked_hash_contract_ids"] = sorted(self._expected_ids())

    def pytest_deselected(self, items: list[pytest.Item]) -> None:
        """Record contract items filtered out during collection."""
        self.deselected.update(
            item.nodeid for item in items if _contract_item(item.nodeid)
        )

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        """Check collected entry IDs against the on-disk contract independently."""
        if getattr(self.config.option, "numprocesses", 0):
            # With xdist, the workers collect. The controller sees the reports.
            return
        from orcapod.contexts import get_default_context
        from tests.test_hashing.golden import cases, store

        version = get_default_context().version
        manifest = store.read_json(store.manifest_path(store.PROJECT_ROOT, version))
        pinned = store.load_folder(store.golden_folder(store.PROJECT_ROOT, manifest))
        expected = {
            f"{group}:{entry}" for group, entries in pinned.items() for entry in entries
        }
        prefix = f"{HASH_DIRECTORY}test_golden_hashes.py::test_golden_entry["
        collected = Counter(
            item.nodeid[len(prefix) : -1]
            for item in session.items
            if item.nodeid.startswith(prefix)
        )
        missing = expected - collected.keys()
        extra = collected.keys() - expected
        repeated = {entry for entry, count in collected.items() if count != 1}
        selected_ids = {
            item.nodeid for item in session.items if _contract_item(item.nodeid)
        }
        missing_contract = self._expected_ids() - selected_ids
        missing_files = self.contract_files - {
            nodeid.partition("::")[0] for nodeid in selected_ids
        }
        unavailable = set(cases.OPTIONAL_GROUPS) - set(cases.available_groups())
        if (
            missing
            or extra
            or repeated
            or missing_files
            or unavailable
            or self.deselected
            or missing_contract
        ):
            raise pytest.UsageError(
                "Incomplete locked hash contract: "
                f"missing IDs={sorted(missing)}, extra IDs={sorted(extra)}, "
                f"repeated IDs={sorted(repeated)}, missing files={sorted(missing_files)}, "
                f"unavailable groups={sorted(unavailable)}, "
                f"deselected IDs={sorted(self.deselected)}, "
                f"missing contract IDs={sorted(missing_contract)}"
            )

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Notice optional-package skips and xfails as well as ordinary skips."""
        if _contract_item(report.nodeid) and (
            report.skipped or hasattr(report, "wasxfail")
        ):
            self.unexecuted.add(report.nodeid)

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        """Fail the run when a hash contract case was skipped or xfailed."""
        if self.unexecuted and not hasattr(self.config, "workerinput"):
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    def pytest_terminal_summary(self, terminalreporter: TerminalReporter) -> None:
        """Name each hash contract case that failed to run."""
        if self.unexecuted:
            terminalreporter.write_sep("=", "Unexecuted locked hash contract tests")
            for nodeid in sorted(self.unexecuted):
                terminalreporter.write_line(nodeid)
