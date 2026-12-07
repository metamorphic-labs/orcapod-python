"""Behavior checks for the quick selection and distinct test inputs."""

import builtins
import json
import os
import runpy
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import suppress
from textwrap import dedent
from typing import Any
from random import Random
from itertools import product
from pathlib import Path

import polars as pl
import pytest

from tests import profiles, quick_inventory

ROOT = Path(__file__).resolve().parents[2]
MUTATION_SCRIPT = ROOT / "docs/dev/scripts/quick_profile/mutation.py"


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


def test_mutation_experiment_recognizes_xdist_fail_fast(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """xdist reports stop-after-failure as exit 2, which also signals interruption."""
    real_import = builtins.__import__

    def import_without_fcntl(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "fcntl":
            raise ModuleNotFoundError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_fcntl)
    classify = runpy.run_path(str(MUTATION_SCRIPT))["pytest_detected_fault"]
    assert classify(2, "xdist.dsession.Interrupted: stopping after 1 failures")
    assert classify(2, "ERROR collecting tests/test_synthetic.py")
    assert not classify(2, "KeyboardInterrupt")
    assert not classify(4, "pytest: error: unrecognized arguments")


def test_pairwise_selected_set_is_independent_of_input_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reversals and shuffles change only the presentation of selected rows."""
    rows = list(product(range(2), repeat=3))
    monkeypatch.setattr(profiles, "_quick", True)
    expected = set(profiles.pairwise(rows, axes=tuple))
    assert set(profiles.pairwise(rows[::-1], axes=tuple)) == expected

    rng = Random(714)
    for _ in range(8):
        rng.shuffle(rows)
        assert profiles.pairwise(rows, axes=tuple) == [
            row for row in rows if row in expected
        ]


COLLECT_SCRIPT = """
import json
import sys

import pytest


class RecordIds:
    @pytest.hookimpl(wrapper=True)
    def pytest_collection_modifyitems(self, items):
        if sys.argv[1] == "reverse":
            items.reverse()
        yield

    def pytest_collection_finish(self, session):
        print("NODE_IDS=" + json.dumps([item.nodeid for item in session.items]))


operator_cases = json.loads(sys.argv[2])
with pytest.MonkeyPatch.context() as patch:
    if operator_cases is not None:
        from tests import quick_inventory

        patch.setattr(quick_inventory, "QUICK_OPERATOR_CASES", frozenset(operator_cases))
    raise SystemExit(pytest.main(
        ["--collect-only", "-q", "-n", "0", *sys.argv[3:]],
        plugins=[RecordIds()],
    ))
"""


def _collected(
    *paths: str,
    profile: str,
    reverse: bool = False,
    operator_cases: tuple[str, ...] | None = None,
) -> set[str]:
    """Collect real node IDs in a fresh interpreter before test modules load."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            COLLECT_SCRIPT,
            "reverse" if reverse else "forward",
            json.dumps(operator_cases),
            f"--test-profile={profile}",
            *paths,
        ],
        cwd=ROOT,
        env={**os.environ, "PYTEST_ADDOPTS": ""},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    line = next(
        line for line in result.stdout.splitlines() if line.startswith("NODE_IDS=")
    )
    return set(json.loads(line.removeprefix("NODE_IDS=")))


def test_reversing_collected_items_keeps_the_same_quick_node_ids() -> None:
    """Exercise the shared grid hook against pytest's actual collected items."""
    (path,) = quick_inventory.SHARED_GRIDS
    forward = _collected(path, profile="quick")
    assert forward
    assert _collected(path, profile="quick", reverse=True) == forward


def test_collected_quick_cases_match_the_central_inventory() -> None:
    """Check the operator labels and full-only function and node exclusions."""
    operator_case = (
        "tests/test_core/operators/test_async_sync_equivalence.py"
        "::test_async_rows_equal_sync_rows"
    )
    deep_capture = quick_inventory.DEEP_CAPTURE
    loaded_readback = quick_inventory.LOADED_READBACK
    quick = _collected(operator_case, deep_capture, loaded_readback, profile="quick")
    assert {node for node in quick if node.startswith(f"{operator_case}[")} == {
        f"{operator_case}[{label}]" for label in quick_inventory.QUICK_OPERATOR_CASES
    }

    full = _collected(deep_capture, loaded_readback, profile="full")
    assert quick_inventory.FULL_ONLY_NODE_IDS <= full
    assert quick_inventory.FULL_ONLY_FUNCTIONS <= {
        node.partition("[")[0] for node in full
    }
    expected = {
        node
        for node in full
        if node not in quick_inventory.FULL_ONLY_NODE_IDS
        and node.partition("[")[0] not in quick_inventory.FULL_ONLY_FUNCTIONS
    }
    assert {
        node for node in quick if node.startswith((deep_capture, loaded_readback))
    } == expected


def test_quick_collection_follows_changes_to_the_operator_inventory() -> None:
    """Patch the central allowlist before test import and check the real collection."""
    operator_case = (
        "tests/test_core/operators/test_async_sync_equivalence.py"
        "::test_async_rows_equal_sync_rows"
    )
    newly_selected = "join_2_reversed"
    assert newly_selected not in quick_inventory.QUICK_OPERATOR_CASES
    assert "join_2" in quick_inventory.QUICK_OPERATOR_CASES
    changed: set[str] = {
        label for label in quick_inventory.QUICK_OPERATOR_CASES if label != "join_2"
    }
    changed.add(newly_selected)
    quick = _collected(
        operator_case, profile="quick", operator_cases=tuple(sorted(changed))
    )
    assert quick == {f"{operator_case}[{label}]" for label in changed}


SIGNAL_SCRIPT = r"""
import runpy
import sys

tool = runpy.run_path(sys.argv[1])
main = tool["main"]
from pathlib import Path
main.__globals__["ROOT"] = Path(sys.argv[3])


def measure(root, *args):
    (root / "src" / "pytest.py").write_text(
        'import json, os, signal\n'
        'from pathlib import Path\n'
        'ready = Path(os.environ["MUTATION_TEST_READY"])\n'
        'stage = ready.with_suffix(".tmp")\n'
        'stage.write_text(json.dumps([os.getpid(), str(Path.cwd())]))\n'
        'stage.replace(ready)\n'
        'signal.pause()\n'
    )
    edit = tool["Mutant"]("src/orcapod/__init__.py", 0, 0, 1, "test", "# injected\n")
    with tool["injected"](root, edit):
        kwargs = {"stop_requested": args[2]} if len(args) >= 3 else {}
        if len(args) >= 4:
            kwargs["lock_fd"] = args[3]
        tool["run_suite"](root, "quick", 0, 60.0, **kwargs)


main.__globals__["measure"] = measure
sys.argv = [sys.argv[1], "--report", sys.argv[2]]
main()
"""


@pytest.fixture
def mutation_process(
    tmp_path: Path,
) -> Iterator[tuple[subprocess.Popen[str], int, Path, Path]]:
    """Start the real runner on a synthetic checkout with a live child group."""
    if os.name != "posix":
        pytest.skip("The mutation runner uses POSIX signals and file locking")
    repo = tmp_path / "repo"
    source = repo / "src/orcapod/__init__.py"
    source.parent.mkdir(parents=True)
    _ = source.write_text("# original\n")
    for command in [
        ["git", "init", "-q"],
        ["git", "add", "."],
        [
            "git",
            "-c",
            "user.name=Synthetic Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "Add synthetic source",
        ],
    ]:
        _ = subprocess.run(command, cwd=repo, capture_output=True, check=True)

    ready = tmp_path / "ready.json"
    group: int | None = None
    root: Path | None = None
    with subprocess.Popen(
        [
            sys.executable,
            "-c",
            SIGNAL_SCRIPT,
            str(MUTATION_SCRIPT),
            str(tmp_path / "report.json"),
            str(repo),
        ],
        cwd=ROOT,
        env={**os.environ, "TMPDIR": str(tmp_path), "MUTATION_TEST_READY": str(ready)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    ) as runner:
        try:
            deadline = time.monotonic() + 30
            while not ready.exists():
                if runner.poll() is not None:
                    pytest.fail(runner.communicate()[1])
                assert time.monotonic() < deadline, (
                    "synthetic pytest child never started"
                )
                time.sleep(0.01)

            group, snapshot = json.loads(ready.read_text())
            assert isinstance(group, int)
            root = Path(snapshot)
            assert (
                (root / "src/orcapod/__init__.py")
                .read_bytes()
                .startswith(b"# injected\n")
            )
            os.killpg(group, 0)
            yield runner, group, root, repo / ".git/orcapod-mutation.lock"
        finally:
            if runner.poll() is None:
                runner.kill()
            if group is not None:
                with suppress(ProcessLookupError):
                    os.killpg(group, signal.SIGKILL)
            if root is not None and root.exists():
                shutil.rmtree(root)


def test_mutation_sigterm_removes_snapshot_and_kills_child_group(
    mutation_process: tuple[subprocess.Popen[str], int, Path, Path],
) -> None:
    """Terminate the runner along with its injected file and child process group."""
    runner, group, root, _ = mutation_process
    runner.send_signal(signal.SIGTERM)
    _, stderr = runner.communicate(timeout=10)
    assert not root.exists(), "SIGTERM left a private snapshot behind"
    with pytest.raises(ProcessLookupError):
        os.killpg(group, 0)
    assert runner.returncode == 128 + signal.SIGTERM, stderr


def test_mutation_child_holds_lock_after_parent_is_killed(
    mutation_process: tuple[subprocess.Popen[str], int, Path, Path],
) -> None:
    """A second runner cannot acquire the lease while orphaned pytest is running."""
    import fcntl

    runner, group, _, lock_path = mutation_process
    runner.kill()
    assert runner.wait(timeout=10) == -signal.SIGKILL
    os.killpg(group, 0)
    with lock_path.open("a") as second_runner:
        with pytest.raises(BlockingIOError):
            fcntl.flock(second_runner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.killpg(group, signal.SIGKILL)
        deadline = time.monotonic() + 10
        while True:
            try:
                fcntl.flock(second_runner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                assert time.monotonic() < deadline, (
                    "pytest exited without releasing the lock"
                )
                time.sleep(0.01)


def test_ci_uses_line_coverage_on_the_existing_workflow_jobs() -> None:
    """Pin workflow coverage modes and the main job's tracer choice."""
    workflows = ROOT / ".github/workflows"
    branch_workflows = {
        workflow.name
        for workflow in workflows.glob("*.yml")
        if "--cov-branch" in workflow.read_text()
    }
    assert branch_workflows == set()
    main = (workflows / "run-tests.yml").read_text()
    assert "matrix.python-version == '3.11' && 'ctrace' || 'sysmon'" in main
    assert "--cov=src --cov-report=xml" in main


def test_ci_command_blocks_match() -> None:
    """Keep both agent instruction files on the same CI commands."""
    blocks: list[list[str]] = []
    for file in ("CLAUDE.md", ".zed/rules"):
        section = (
            (ROOT / file).read_text().split("## Lint, format and type checks", 1)[1]
        )
        block = section.split("What runs where", 1)[0]
        blocks.append(
            [
                line.strip()
                for line in block.splitlines()
                if line.strip().startswith("uv run ")
            ]
        )
    assert blocks[0] == blocks[1]


def test_release_docs_describe_ci_gate_and_opt_in_rerun() -> None:
    """Keep the exact-commit gate and rerun default visible in the release guide."""
    release_docs = (ROOT / "RELEASING.md").read_text()
    release_ci = release_docs.split("\n## Release CI gate", 1)[1].split("\n## ", 1)[0]
    requirements = " ".join(release_ci.lower().split())
    for term in (
        "exact release sha",
        "push",
        "manual workflow dispatch",
        "latest attempt",
        "successful jobs",
        "3.11",
        "3.12",
        "3.13",
        "`tests (3.x)`",
        "`specification tests (3.x)`",
        "`postgresql tests (3.x)`",
        "by default",
        "`rerun_tests` is off",
        "another branch",
        "always reruns the main suite",
    ):
        assert term in requirements


@pytest.mark.parametrize(
    ("branch", "rerun_tests", "expected"),
    [
        ("main", "false", "false"),
        ("main", "true", "true"),
        ("hotfix/0.1.x", "false", "true"),
        ("Main", "false", "true"),
    ],
)
def test_release_resolves_required_test_rerun(
    tmp_path: Path, branch: str, rerun_tests: str, expected: str
) -> None:
    """Exercise the workflow's branch resolution with a synthetic GitHub response."""
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("The release workflow runs Bash")
    release = (ROOT / ".github/workflows/release.yml").read_text()
    resolve = release.split("        id: resolve\n", 1)[1].split("\n      - name:", 1)[
        0
    ]
    script = dedent(resolve.split("        run: |\n", 1)[1])
    stubs = 'jq() { printf "%s" "$BRANCH"; }\ngh() { printf "%040d" 0; }\n'
    output = tmp_path / "output"
    _ = subprocess.run(
        [bash, "-e", "-c", stubs + script],
        env={
            **os.environ,
            "BRANCH": branch,
            "RERUN_TESTS": rerun_tests,
            "GITHUB_REPOSITORY": "example/project",
            "GITHUB_OUTPUT": str(output),
        },
        check=True,
    )
    assert f"run_tests={expected}" in output.read_text().splitlines()


def test_release_test_and_build_use_the_resolved_rerun_requirement() -> None:
    """Require successful tests when enabled and allow skipping only when disabled."""
    release = (ROOT / ".github/workflows/release.yml").read_text()
    validation, jobs = release.split("\n  test:\n", 1)
    assert "run_tests: ${{ steps.resolve.outputs.run_tests }}" in validation
    assert "RUN_TESTS: ${{ steps.resolve.outputs.run_tests }}" in validation
    requirement = "needs.validate-branch.outputs.run_tests"
    test_job = jobs.split("\n  license-check:\n", 1)[0]
    assert f"if: ${{{{ {requirement} == 'true' }}}}" in test_job

    build = jobs.split("\n  build:\n", 1)[1].split("    runs-on:", 1)[0]
    condition = " ".join(build.split("    if: >-\n", 1)[1].split())
    assert condition == (
        "${{ !cancelled() && needs.validate-branch.result == 'success' "
        "&& needs.license-check.result == 'success' && ( "
        f"({requirement} == 'true' && needs.test.result == 'success') "
        f"|| ({requirement} == 'false' && needs.test.result == 'skipped') ) }}}}"
    )


def test_profile_artifact_pin_matches_release() -> None:
    """Keep the annotation for the shared upload action pin accurate."""
    workflows = ROOT / ".github/workflows"
    release = (workflows / "release.yml").read_text()
    main = (workflows / "run-tests.yml").read_text()
    expected_pin = "uses: actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02  # v4.6.2"
    assert expected_pin in release
    assert [
        line.strip()
        for line in main.splitlines()
        if "uses: actions/upload-artifact@" in line
    ] == [expected_pin] * 2


def test_quick_profile_change_is_recorded_in_the_changelog() -> None:
    """Keep the CI note when the release folds the fragment into the changelog."""
    fragment = ROOT / "changelog.d/ITL-1985.md"
    changelog = fragment if fragment.exists() else ROOT / "CHANGELOG.md"
    assert "Pull-request CI runs a quick behavior suite" in changelog.read_text()


@pytest.mark.parametrize("selector", ["-k", "--deselect"])
def test_locked_hash_contract_rejects_a_single_deselected_test(selector: str) -> None:
    """A non-golden contract item is required even if its file still has tests."""
    from tests.locked_hash_contract import HASH_DIRECTORY, HASH_FILES

    target = "test_head_at_the_release_passes"
    nodeid = f"tests/test_check_golden_tags.py::{target}"
    args = ["-k", f"not {target}"] if selector == "-k" else [f"--deselect={nodeid}"]
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-n",
            "0",
            "--collect-only",
            "-q",
            "--locked-hash-contract",
            HASH_DIRECTORY,
            *sorted(HASH_FILES),
            *args,
        ],
        cwd=ROOT,
        env={**os.environ, "PYTEST_ADDOPTS": ""},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == pytest.ExitCode.USAGE_ERROR, (
        result.stdout + result.stderr
    )
    assert "Incomplete locked hash contract" in result.stderr
    assert f"deselected IDs=['{nodeid}']" in result.stderr


@pytest.mark.parametrize("registered", [False, True])
def test_release_uses_locked_contract_only_when_checkout_registers_it(
    registered: bool,
) -> None:
    """Execute the release step with old and new pytest option sets."""
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("The release workflow runs Bash")
    release = (ROOT / ".github/workflows/release.yml").read_text()
    step = release.split("      - name: Run tests\n", 1)[1].split(
        "\n  license-check:", 1
    )[0]
    command = step.split("\n        run: ", 1)[1].rstrip()
    script = dedent(command.removeprefix("|\n")).replace(
        "${{ matrix.python-version }}", "3.13"
    )
    stub = """
    uv() {
        if [[ "${*: -1}" == "--help" ]]; then
            printf '%s\n' "pytest help probed" >&2
            printf '%s\n' "$PYTEST_HELP"
        else
            printf '%s\n' "$@"
        fi
    }
    """
    help_output = (
        "  --locked-hash-contract  Require the full hash contract"
        if registered
        else "  -k EXPRESSION"
    )
    result = subprocess.run(
        [bash, "-e", "-c", dedent(stub) + script],
        env={**os.environ, "PYTEST_HELP": help_output, "RELEASE_PYTHON": "3.13"},
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    assert result.stderr.strip() == "pytest help probed"
    flags = ["--locked-hash-contract"] if registered else []
    assert result.stdout.splitlines() == [
        "run",
        "--python",
        "3.13",
        "pytest",
        "-n",
        "logical",
        *flags,
        "-m",
        "not postgres",
        "--tb=short",
        "-q",
    ]


@pytest.mark.parametrize("pyargs", [False, True], ids=["path", "pyargs"])
def test_locked_hash_contract_rejects_a_partial_file_target(pyargs: bool) -> None:
    """Selecting a single node cannot replace its contract file."""
    from tests.locked_hash_contract import HASH_DIRECTORY, HASH_FILES

    file = "tests/test_check_golden_tags.py"
    module = "tests.test_check_golden_tags" if pyargs else file
    node = f"{module}::test_head_at_the_release_passes"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-n",
            "0",
            "--collect-only",
            "-q",
            "--locked-hash-contract",
            *(["--pyargs"] if pyargs else []),
            HASH_DIRECTORY,
            *sorted(HASH_FILES - {file}),
            node,
        ],
        cwd=ROOT,
        env={**os.environ, "PYTEST_ADDOPTS": ""},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == pytest.ExitCode.USAGE_ERROR, (
        result.stdout + result.stderr
    )
    assert "missing contract IDs=" in result.stderr
    assert f"{file}::test_a_tag_that_released_nothing_is_not_checked" in result.stderr
