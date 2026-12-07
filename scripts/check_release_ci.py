"""Require successful Python matrix jobs for the exact release commit."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TypedDict, cast

SUITES = {
    "run-tests.yml": "Tests",
    "run-specification-tests.yml": "Specification tests",
    "run-postgres-tests.yml": "PostgreSQL tests",
}
PYTHON_VERSIONS = ("3.11", "3.12", "3.13")
API_ERRORS = (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError)


class Run(TypedDict):
    """Workflow run metadata returned by GitHub Actions."""

    id: int
    head_sha: str
    event: str
    run_attempt: int


class Job(TypedDict):
    """Job metadata from a particular attempt of a workflow run."""

    name: str
    conclusion: str | None


GetPages = Callable[[str], list[dict[str, object]]]


def github_pages(path: str) -> list[dict[str, object]]:
    """Read GitHub REST API responses as a list of objects."""
    response = subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", path], text=True
    )
    return cast("list[dict[str, object]]", json.loads(response))


def records(pages: list[dict[str, object]], key: str) -> Iterator[object]:
    """Yield records from a paginated collection."""
    for page in pages:
        yield from cast("list[object]", page[key])


def attempt_failure(get_pages: GetPages, path: str, attempt: int) -> str | None:
    """Report why the checked attempt is no longer current and successful."""
    (current,) = get_pages(path)
    current_attempt = current["run_attempt"]
    status = current["status"]
    conclusion = current["conclusion"]
    if current_attempt == attempt and status == "completed" and conclusion == "success":
        return None
    return f"current attempt {current_attempt} has status {status} and conclusion {conclusion}"


def check_release_ci(
    repository: str, sha: str, get_pages: GetPages = github_pages
) -> tuple[dict[str, int], list[str]]:
    """Find one qualifying run per suite and report every failing suite."""
    actions = f"repos/{repository}/actions"
    matches: dict[str, tuple[int, int]] = {}
    errors: list[str] = []
    for workflow, suite in SUITES.items():
        required = [f"{suite} ({version})" for version in PYTHON_VERSIONS]
        failures: list[str] = []
        try:
            runs = cast(
                "Iterator[Run]",
                records(
                    get_pages(f"{actions}/workflows/{workflow}/runs?head_sha={sha}"),
                    "workflow_runs",
                ),
            )
            for run in runs:
                if run["head_sha"] != sha or run["event"] not in {
                    "push",
                    "workflow_dispatch",
                }:
                    continue
                run_id = run["id"]
                attempt = run["run_attempt"]
                jobs = cast(
                    "Iterator[Job]",
                    records(
                        get_pages(f"{actions}/runs/{run_id}/attempts/{attempt}/jobs"),
                        "jobs",
                    ),
                )
                passed = {job["name"] for job in jobs if job["conclusion"] == "success"}
                missing = [name for name in required if name not in passed]
                if missing:
                    reason = f"missing successful jobs: {', '.join(missing)}"
                else:
                    # A new attempt can start while the API still serves the old jobs.
                    reason = attempt_failure(
                        get_pages, f"{actions}/runs/{run_id}", attempt
                    )
                    if reason is None:
                        matches[workflow] = (run_id, attempt)
                        break
                failures.append(f"run {run_id} attempt {attempt}: {reason}")
        except API_ERRORS:
            failures.append(f"could not verify jobs: {', '.join(required)}")
        if workflow not in matches:
            if not failures:
                failures.append(f"missing successful jobs: {', '.join(required)}")
            errors.extend(f"{workflow} at {sha}: {failure}" for failure in failures)

    run_ids = {workflow: run_id for workflow, (run_id, _) in matches.items()}
    if errors:
        return run_ids, errors

    # An earlier suite can start a new attempt while a later suite is checked.
    for workflow, (run_id, attempt) in matches.items():
        try:
            reason = attempt_failure(get_pages, f"{actions}/runs/{run_id}", attempt)
        except API_ERRORS:
            reason = "could not verify current attempt"
        if reason is not None:
            del run_ids[workflow]
            errors.append(
                f"{workflow} at {sha}: final recheck of run {run_id} attempt {attempt}: {reason}"
            )
    return run_ids, errors


class Arguments(argparse.Namespace):
    """Command-line arguments for the release gate."""

    repository: str = ""
    sha: str = ""
    rerun_tests: bool = False


def main() -> int:
    """Validate release CI and write the selected runs to the Actions summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("repository", help="GitHub owner/repository")
    _ = parser.add_argument("sha", help="The resolved release commit")
    _ = parser.add_argument("--rerun-tests", action="store_true")
    args = Arguments()
    _ = parser.parse_args(namespace=args)
    matches, errors = check_release_ci(args.repository, args.sha)
    if errors:
        for error in errors:
            print(f"::error::{error}", file=sys.stderr)
        return 1

    lines = ["### Full CI for the release commit", "", f"Commit: `{args.sha}`", ""]
    if not args.rerun_tests:
        lines += ["Release tests are not rerun (`rerun_tests` is off).", ""]
    for workflow, run_id in matches.items():
        url = (
            f"{os.environ['GITHUB_SERVER_URL']}/{args.repository}/actions/runs/{run_id}"
        )
        lines.append(f"- {SUITES[workflow]}: [run {run_id}]({url})")
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
        _ = summary.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
