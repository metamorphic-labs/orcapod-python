"""Exercise the release gate against paginated GitHub Actions API responses."""

import subprocess
import sys
from pathlib import Path

import pytest

from scripts import check_release_ci

REPOSITORY = "example/project"
SHA = "a" * 40
ACTIONS = f"repos/{REPOSITORY}/actions"
SUITES = (
    ("run-tests.yml", "Tests"),
    ("run-specification-tests.yml", "Specification tests"),
    ("run-postgres-tests.yml", "PostgreSQL tests"),
)


def runs(workflow: str) -> str:
    """Return the API path for runs of a workflow at the release SHA."""
    return f"{ACTIONS}/workflows/{workflow}/runs?head_sha={SHA}"


def run_details(run_id: int) -> str:
    """Return the API path for the latest state of a specific run."""
    return f"{ACTIONS}/runs/{run_id}"


def jobs(run_id: int, attempt: int = 1) -> str:
    """Return the API path for jobs in a specific attempt."""
    return f"{ACTIONS}/runs/{run_id}/attempts/{attempt}/jobs"


@pytest.fixture
def github() -> dict[str, list[dict[str, object]]]:
    """Provide a qualifying push or dispatch run for each suite."""
    responses: dict[str, list[dict[str, object]]] = {}
    for run_id, (workflow, suite) in enumerate(SUITES, start=1):
        run: dict[str, object] = {
            "id": run_id,
            "head_sha": SHA,
            "event": "push" if run_id == 1 else "workflow_dispatch",
            "status": "completed",
            "conclusion": "success",
            "run_attempt": 1,
        }
        responses[runs(workflow)] = [
            {"workflow_runs": []},
            {"workflow_runs": [run]},
        ]
        responses[run_details(run_id)] = [run.copy()]
        responses[jobs(run_id)] = [
            {"jobs": [{"name": f"{suite} (3.11)", "conclusion": "success"}]},
            {
                "jobs": [
                    {"name": f"{suite} (3.12)", "conclusion": "success"},
                    {"name": f"{suite} (3.13)", "conclusion": "success"},
                ]
            },
        ]
    return responses


def test_all_green(github: dict[str, list[dict[str, object]]]) -> None:
    """Use all API pages and accept both eligible event types."""
    assert check_release_ci.check_release_ci(REPOSITORY, SHA, github.__getitem__) == (
        {
            "run-tests.yml": 1,
            "run-specification-tests.yml": 2,
            "run-postgres-tests.yml": 3,
        },
        [],
    )


def test_reports_missing_and_skipped_jobs(
    github: dict[str, list[dict[str, object]]],
) -> None:
    """Collect missing and skipped jobs across suites even if the runs are green."""
    github[jobs(1)][0] = {"jobs": []}
    github[jobs(2)][0] = {
        "jobs": [{"name": "Specification tests (3.11)", "conclusion": "skipped"}]
    }
    matches, errors = check_release_ci.check_release_ci(
        REPOSITORY, SHA, github.__getitem__
    )
    assert matches == {"run-postgres-tests.yml": 3}
    assert len(errors) == 2
    assert "run-tests.yml" in errors[0] and "Tests (3.11)" in errors[0]
    assert "run-specification-tests.yml" in errors[1]
    assert "Specification tests (3.11)" in errors[1]


def test_failed_latest_attempt_cannot_use_earlier_success(
    github: dict[str, list[dict[str, object]]],
) -> None:
    """Require the selected attempt's own results even with earlier passing jobs."""
    github[runs("run-postgres-tests.yml")] = [
        {
            "workflow_runs": [
                {
                    "id": 3,
                    "head_sha": SHA,
                    "event": "push",
                    "status": "completed",
                    "conclusion": "failure",
                    "run_attempt": 2,
                }
            ]
        }
    ]
    github[jobs(3, 2)] = [
        github[jobs(3)][0],
        {
            "jobs": [
                {"name": "PostgreSQL tests (3.12)", "conclusion": "success"},
                {"name": "PostgreSQL tests (3.13)", "conclusion": "failure"},
            ]
        },
    ]
    matches, errors = check_release_ci.check_release_ci(
        REPOSITORY, SHA, github.__getitem__
    )
    assert "run-postgres-tests.yml" not in matches
    assert len(errors) == 1
    assert "attempt 2" in errors[0] and "PostgreSQL tests (3.13)" in errors[0]


@pytest.mark.parametrize(
    ("attempt", "status", "conclusion"),
    [
        (2, "completed", "success"),
        (1, "in_progress", "success"),
        (1, "completed", "failure"),
    ],
)
def test_recheck_rejects_changed_run(
    github: dict[str, list[dict[str, object]]],
    attempt: int,
    status: str,
    conclusion: str,
) -> None:
    """Reject a green matrix when the re-read no longer confirms its attempt."""
    github[run_details(1)][0].update(
        run_attempt=attempt, status=status, conclusion=conclusion
    )
    matches, errors = check_release_ci.check_release_ci(
        REPOSITORY, SHA, github.__getitem__
    )
    assert matches == {"run-specification-tests.yml": 2, "run-postgres-tests.yml": 3}
    assert len(errors) == 1
    assert f"run 1 attempt 1: current attempt {attempt}" in errors[0]
    assert status in errors[0] and conclusion in errors[0]


def test_final_recheck_rejects_rerun_during_later_suite(
    github: dict[str, list[dict[str, object]]],
) -> None:
    """Reject the first suite if it reruns while the last suite is checked."""

    def get_pages(path: str) -> list[dict[str, object]]:
        if path == jobs(3):
            github[run_details(1)][0]["run_attempt"] = 2
        return github[path]

    matches, errors = check_release_ci.check_release_ci(REPOSITORY, SHA, get_pages)

    assert matches == {"run-specification-tests.yml": 2, "run-postgres-tests.yml": 3}
    assert len(errors) == 1
    assert "run-tests.yml" in errors[0]
    assert "run 1 attempt 1: current attempt 2" in errors[0]


@pytest.mark.parametrize(
    ("head_sha", "event"),
    [("b" * 40, "push"), (SHA, "pull_request"), (SHA, "merge_group")],
)
def test_ineligible_run_cannot_count(
    github: dict[str, list[dict[str, object]]], head_sha: str, event: str
) -> None:
    """Reject a green run on another SHA or from a PR or merge queue event."""
    github[runs("run-tests.yml")] = [
        {
            "workflow_runs": [
                {
                    "id": 1,
                    "head_sha": head_sha,
                    "event": event,
                    "status": "completed",
                    "conclusion": "success",
                    "run_attempt": 1,
                }
            ]
        }
    ]
    matches, errors = check_release_ci.check_release_ci(
        REPOSITORY, SHA, github.__getitem__
    )
    assert "run-tests.yml" not in matches
    assert len(errors) == 1
    assert all(
        f"Tests ({version})" in errors[0] for version in ("3.11", "3.12", "3.13")
    )


def test_api_failure_blocks_release(github: dict[str, list[dict[str, object]]]) -> None:
    """Require proof from GitHub for every suite."""

    def get_pages(path: str) -> list[dict[str, object]]:
        if path == jobs(1):
            raise subprocess.CalledProcessError(1, "gh")
        return github[path]

    matches, errors = check_release_ci.check_release_ci(REPOSITORY, SHA, get_pages)
    assert "run-tests.yml" not in matches
    assert len(errors) == 1
    assert "could not verify jobs" in errors[0]


@pytest.mark.parametrize("rerun_tests", [False, True])
def test_summary_links_qualifying_runs(
    github: dict[str, list[dict[str, object]]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    rerun_tests: bool,
) -> None:
    """Link all qualifying runs and report the default release behavior."""
    check = check_release_ci.check_release_ci

    def check_from_fixture(
        repository: str, sha: str
    ) -> tuple[dict[str, int], list[str]]:
        return check(repository, sha, github.__getitem__)

    monkeypatch.setattr(check_release_ci, "check_release_ci", check_from_fixture)
    argv = ["check_release_ci.py", REPOSITORY, SHA]
    if rerun_tests:
        argv.append("--rerun-tests")
    monkeypatch.setattr(sys, "argv", argv)
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.example")

    assert check_release_ci.main() == 0
    content = summary.read_text()
    assert ("Release tests are not rerun" in content) is not rerun_tests
    for run_id in (1, 2, 3):
        assert (
            f"[run {run_id}](https://github.example/{REPOSITORY}/actions/runs/{run_id})"
            in content
        )
