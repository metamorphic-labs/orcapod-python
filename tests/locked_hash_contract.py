"""Require complete golden and hash-label execution in locked environments."""

from collections import Counter

import pytest
from _pytest.terminal import TerminalReporter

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


class LockedHashContract:
    """Validate each collection and check runtime reports on the controller."""

    def __init__(self, config: pytest.Config) -> None:
        self.config = config
        self.unexecuted: set[str] = set()
        self.deselected: set[str] = set()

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
        contract_files = HASH_FILES | {
            path.relative_to(self.config.rootpath).as_posix()
            for path in (self.config.rootpath / HASH_DIRECTORY).rglob("test_*.py")
        }
        missing_files = contract_files - {
            item.nodeid.partition("::")[0] for item in session.items
        }
        unavailable = set(cases.OPTIONAL_GROUPS) - set(cases.available_groups())
        narrowed = []
        for arg in self.config.args:
            filename, separator, _ = arg.partition("::")
            if not separator:
                continue
            path = (self.config.invocation_params.dir / filename).resolve()
            if path.is_relative_to(self.config.rootpath) and _contract_item(
                path.relative_to(self.config.rootpath).as_posix()
            ):
                narrowed.append(arg)
        if (
            missing
            or extra
            or repeated
            or missing_files
            or unavailable
            or self.deselected
            or narrowed
        ):
            raise pytest.UsageError(
                "Incomplete locked hash contract: "
                f"missing IDs={sorted(missing)}, extra IDs={sorted(extra)}, "
                f"repeated IDs={sorted(repeated)}, missing files={sorted(missing_files)}, "
                f"unavailable groups={sorted(unavailable)}, "
                f"deselected IDs={sorted(self.deselected)}, "
                f"partial contract targets={sorted(narrowed)}"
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
