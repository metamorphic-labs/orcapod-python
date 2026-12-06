"""Measure quick and full pytest fault detection on a seeded sample of source edits."""

from __future__ import annotations

import argparse
import ast
import json
import math
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from types import CodeType
from typing import Any

ROOT = Path(__file__).resolve().parents[4]
SOURCE = Path("src/orcapod")
COMPARISONS: dict[type[ast.cmpop], type[ast.cmpop]] = {
    ast.Eq: ast.NotEq,
    ast.NotEq: ast.Eq,
    ast.Lt: ast.LtE,
    ast.LtE: ast.Lt,
    ast.Gt: ast.GtE,
    ast.GtE: ast.Gt,
    ast.Is: ast.IsNot,
    ast.IsNot: ast.Is,
    ast.In: ast.NotIn,
    ast.NotIn: ast.In,
}


@dataclass(frozen=True)
class Mutant:
    """One replacement at CPython AST byte offsets in a source file."""

    path: str
    start: int
    end: int
    line: int
    kind: str
    replacement: str

    def apply(self, original: bytes) -> bytes:
        """Splice the replacement into the original source."""
        return original[: self.start] + self.replacement.encode() + original[self.end :]


class Candidates(ast.NodeVisitor):
    """Collect small edits, using only bound argument names for wrong returns."""

    def __init__(self, path: str, source: bytes) -> None:
        self.path = path
        self.source = source
        self.offsets = [0]
        for line in source.splitlines(keepends=True):
            self.offsets.append(self.offsets[-1] + len(line))
        self.results: dict[tuple[int, int, str], Mutant] = {}
        self.arguments: list[str] = []

    def edit(self, node: ast.expr | ast.stmt, replacement: str, kind: str) -> None:
        """Record an edit with exact span and avoid duplicates."""
        if node.end_lineno is None or node.end_col_offset is None:
            return
        start = self.offsets[node.lineno - 1] + node.col_offset
        end = self.offsets[node.end_lineno - 1] + node.end_col_offset
        if self.source[start:end] != replacement.encode():
            self.results.setdefault(
                (start, end, replacement),
                Mutant(self.path, start, end, node.lineno, kind, replacement),
            )

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        """Track bound positional and keyword-only arguments and mutate simple defaults."""
        for default in [*node.args.defaults, *node.args.kw_defaults]:
            if isinstance(default, ast.Constant):
                if isinstance(default.value, bool):
                    self.edit(default, repr(not default.value), "wrong default")
                elif isinstance(default.value, int):
                    self.edit(default, repr(default.value + 1), "wrong default")
        parent = self.arguments
        self.arguments = [
            arg.arg
            for arg in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]
            if arg.arg not in {"self", "cls"}
        ]
        self.generic_visit(node)
        self.arguments = parent

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Return(self, node: ast.Return) -> None:
        """Substitute another argument of the function for a simple return name."""
        if isinstance(node.value, ast.Name):
            for name in self.arguments:
                if name != node.value.id:
                    self.edit(node.value, name, "wrong return variable")
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        """Flip booleans and perturb numeric constants by one."""
        if isinstance(node.value, bool):
            self.edit(node, repr(not node.value), "flipped boolean")
        elif isinstance(node.value, int):
            kind = "off by one" if node.value in (0, 1, 2) else "changed constant"
            self.edit(node, repr(node.value + 1), kind)

    def visit_Compare(self, node: ast.Compare) -> None:
        """Flip one comparison operator while retaining all operands."""
        for index, operator in enumerate(node.ops):
            replacement = COMPARISONS.get(type(operator))
            if replacement:
                ops = list(node.ops)
                ops[index] = replacement()
                changed = ast.Compare(
                    left=node.left, ops=ops, comparators=node.comparators
                )
                self.edit(node, f"({ast.unparse(changed)})", "flipped comparison")
        self.generic_visit(node)

    def visit_If(self, node: ast.If | ast.IfExp | ast.While) -> None:
        """Negate a condition or remove one clause of a compound condition."""
        self.edit(node.test, f"(not ({ast.unparse(node.test)}))", "negated condition")
        if isinstance(node.test, ast.BoolOp):
            for index in range(len(node.test.values)):
                values = node.test.values[:index] + node.test.values[index + 1 :]
                changed = (
                    values[0]
                    if len(values) == 1
                    else ast.BoolOp(op=node.test.op, values=values)
                )
                self.edit(node.test, f"({ast.unparse(changed)})", "dropped condition")
        self.generic_visit(node)

    visit_IfExp = visit_If
    visit_While = visit_If

    def visit_Call(self, node: ast.Call) -> None:
        """Swap adjacent simple positional arguments."""
        for index, (left, right) in enumerate(zip(node.args, node.args[1:])):
            if isinstance(left, ast.Name) and isinstance(right, ast.Name):
                args = list(node.args)
                args[index : index + 2] = [right, left]
                changed = ast.Call(func=node.func, args=args, keywords=node.keywords)
                self.edit(node, f"({ast.unparse(changed)})", "swapped arguments")
        self.generic_visit(node)

    def visit_Expr(self, node: ast.Expr) -> None:
        """Turn a standalone call into a pass statement."""
        if isinstance(node.value, ast.Call):
            self.edit(node, "pass", "removed call")
        self.generic_visit(node)


def fingerprint(code: CodeType) -> tuple[Any, ...]:
    """Compare bytecode and its operands recursively, ignoring source positions."""
    return (
        code.co_code,
        code.co_names,
        code.co_varnames,
        code.co_freevars,
        code.co_cellvars,
        code.co_flags,
        code.co_exceptiontable,
        tuple(
            fingerprint(value)
            if isinstance(value, CodeType)
            else (type(value), repr(value))
            for value in code.co_consts
        ),
    )


def sample(root: Path, seed: int, size: int) -> tuple[list[Mutant], int, int]:
    """Sample without replacement, rejecting invalid or bytecode-equivalent edits."""
    candidates: list[Mutant] = []
    sources: dict[str, bytes] = {}
    for path in sorted((root / SOURCE).rglob("*.py")):
        name = path.relative_to(root).as_posix()
        original = path.read_bytes()
        collector = Candidates(name, original)
        collector.visit(ast.parse(original, filename=name))
        candidates.extend(collector.results.values())
        sources[name] = original
    random.Random(seed).shuffle(candidates)

    selected: list[Mutant] = []
    rejected = 0
    originals: dict[str, tuple[Any, ...]] = {}
    for candidate in candidates:
        original = sources[candidate.path]
        if candidate.path not in originals:
            originals[candidate.path] = fingerprint(
                compile(original, candidate.path, "exec", dont_inherit=True)
            )
        try:
            modified = compile(
                candidate.apply(original), candidate.path, "exec", dont_inherit=True
            )
        except SyntaxError:
            rejected += 1
            continue
        if fingerprint(modified) == originals[candidate.path]:
            rejected += 1
            continue
        selected.append(candidate)
        if len(selected) == size:
            return selected, len(candidates), rejected
    raise ValueError(f"Only {len(selected)} eligible mutants for a sample of {size}")


def git(root: Path, *args: str) -> str:
    """Run git with the snapshot or repository as its working directory."""
    return subprocess.check_output(["git", *args], cwd=root, text=True).strip()


@contextmanager
def checkout(revision: str) -> Iterator[Path]:
    """Create an isolated snapshot with git history for golden and package checks."""
    with tempfile.TemporaryDirectory(prefix="orcapod-mutation-") as directory:
        target = Path(directory)
        git(target, "clone", "--quiet", "--shared", "--no-checkout", str(ROOT), ".")
        git(target, "checkout", "--quiet", "--detach", revision)
        yield target


@contextmanager
def injected(root: Path, mutant: Mutant) -> Iterator[None]:
    """Restore the private snapshot even when pytest fails or is interrupted."""
    path = root / mutant.path
    original = path.read_bytes()
    try:
        path.write_bytes(mutant.apply(original))
        yield
    finally:
        path.write_bytes(original)


@contextmanager
def terminate_on_sigterm() -> Iterator[Callable[[], bool]]:
    """Request a graceful exit without interrupting child creation or cleanup."""
    requested = False

    def request_stop(_signum: int, _frame: object) -> None:
        nonlocal requested
        requested = True

    old_handler = signal.signal(signal.SIGTERM, request_stop)
    try:
        yield lambda: requested
    finally:
        signal.signal(signal.SIGTERM, old_handler)


def wait_for_suite(
    proc: subprocess.Popen[bytes], timeout: float, stop_requested: Callable[[], bool]
) -> int:
    """Wait for pytest with a bounded interval between termination checks."""
    deadline = time.monotonic() + timeout
    while not stop_requested():
        remaining = max(0.0, deadline - time.monotonic())
        try:
            return proc.wait(timeout=min(0.25, remaining))
        except subprocess.TimeoutExpired:
            if remaining <= 0.25 and not stop_requested():
                raise
    raise SystemExit(128 + signal.SIGTERM)


def pytest_detected_fault(exit_code: int, output: str) -> bool:
    """Recognize test, collection and mutation-caused import failures."""
    if exit_code == 1:
        return True
    if exit_code == 2:
        return any(
            marker in output
            for marker in (
                "ERROR collecting",
                "xdist.dsession.Interrupted: stopping after",
            )
        )
    return (
        exit_code == 4
        and "while parsing the following warning configuration" in output
        and "/src/orcapod/" in output
    )


def run_suite(
    root: Path,
    profile: str,
    workers: int,
    timeout: float,
    *,
    stop_requested: Callable[[], bool],
    lock_fd: int,
    baseline: bool = False,
) -> dict[str, Any]:
    """Run one suite at a time and terminate the child group on interruption."""
    if stop_requested():
        raise SystemExit(128 + signal.SIGTERM)
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-n",
        str(workers),
        "-q",
        "-x",
        "-o",
        "addopts=",
        "--disable-warnings",
        "--tb=short",
        "--hypothesis-seed=1",
        "-m",
        "not postgres",
        "tests/",
    ]
    if profile == "quick":
        command.append("--test-profile=quick")
    # Tests that launch a Python subprocess inherit the mutation as well.
    env = {
        **os.environ,
        "PYTHONPATH": str(root / "src"),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONHASHSEED": "1",
        "HYPOTHESIS_STORAGE_DIRECTORY": str(root / ".hypothesis"),
    }
    for name in (
        "PYTEST_ADDOPTS",
        "PYTEST_PLUGINS",
        "SPIRAL_INTEGRATION_TESTS",
        "ORCAPOD_SPIRALDB_TEST_PROJECT",
        "ORCAPOD_SPIRALDB_TEST_DATASET",
        "ORCAPOD_SPIRALDB_TEST_TABLE",
        "MINIO_ENDPOINT",
    ):
        env.pop(name, None)
    started = time.monotonic()
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(
            command,
            cwd=root,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            # Keep the lease alive if the runner is killed before pytest exits.
            pass_fds=(lock_fd,),
        )
        try:
            exit_code = wait_for_suite(proc, timeout, stop_requested)
        except BaseException as error:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            _ = proc.wait()
            if not isinstance(error, subprocess.TimeoutExpired):
                raise
            outcome = "timeout"
        else:
            log.seek(max(0, log.tell() - 32_768))
            tail = log.read().decode(errors="replace")
            if exit_code == 0:
                outcome = "survived"
            elif baseline or not pytest_detected_fault(exit_code, tail):
                raise RuntimeError(f"{profile} pytest exited {exit_code}\n{tail}")
            else:
                outcome = "killed"
        if baseline and outcome != "survived":
            raise RuntimeError(f"Clean {profile} baseline {outcome}")
    return {"outcome": outcome, "seconds": round(time.monotonic() - started, 3)}


def wilson(killed: int, total: int) -> tuple[float, float]:
    """Compute a two-sided 95% Wilson score interval."""
    p = killed / total
    z = 1.959963984540054
    denominator = 1 + z * z / total
    center = (p + z * z / (2 * total)) / denominator
    radius = z * math.sqrt((p * (1 - p) + z * z / (4 * total)) / total) / denominator
    return max(0.0, center - radius), min(1.0, center + radius)


def was_killed(result: dict[str, Any]) -> bool:
    """Count timeouts as kills."""
    return result["outcome"] in {"killed", "timeout"}


def summarize(report: dict[str, Any]) -> dict[str, Any]:
    """Produce comparable rates and group the quick misses that full catches."""
    totals: dict[str, Any] = {}
    missed: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in report["mutants"]:
        if not was_killed(row["quick"]) and was_killed(row["full"]):
            mutant = row["edit"]
            missed[mutant["path"]].append(
                {
                    "line": mutant["line"],
                    "kind": mutant["kind"],
                    "full_outcome": row["full"]["outcome"],
                }
            )
    for profile in ("quick", "full"):
        total = len(report["mutants"])
        killed = sum(was_killed(row[profile]) for row in report["mutants"])
        totals[profile] = {
            "killed": killed,
            "total": total,
            "rate": killed / total,
            "wilson95": wilson(killed, total),
        }
    return {"rates": totals, "missed_by_quick": dict(sorted(missed.items()))}


def write_report(path: Path, report: dict[str, Any]) -> None:
    """Checkpoint after each completed suite so an interrupted run can resume."""
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(report, indent=2) + "\n")
    tmp.replace(path)


def measure(
    root: Path,
    args: argparse.Namespace,
    revision: str,
    stop_requested: Callable[[], bool],
    lock_fd: int,
) -> None:
    """Measure the clean baselines, quick sample, and audited full results."""
    mutants, candidates, rejected = sample(root, args.seed, args.sample_size)
    settings = {
        "revision": revision,
        "seed": args.seed,
        "sample_size": args.sample_size,
        "audit": args.audit,
        "workers": args.workers,
        "timeout_factor": args.timeout_factor,
        "baseline_timeout": args.baseline_timeout,
        "python": sys.version,
        "candidate_count": candidates,
        "rejected": rejected,
    }
    edits = [asdict(mutant) for mutant in mutants]
    report: dict[str, Any]
    if args.report.exists():
        report = json.loads(args.report.read_text())
        if (
            report["settings"] != settings
            or [row["edit"] for row in report["mutants"]] != edits
        ):
            raise ValueError("Checkpoint settings or sampled mutants differ")
    else:
        report = {
            "settings": settings,
            "baseline": {},
            "elapsed_seconds": 0.0,
            "mutants": [{"edit": edit} for edit in edits],
        }

    started = time.monotonic()
    previous: float = report["elapsed_seconds"]

    def checkpoint() -> None:
        report["elapsed_seconds"] = round(previous + time.monotonic() - started, 3)
        write_report(args.report, report)

    def execute(profile: str, mutant: Mutant) -> dict[str, Any]:
        timeout = args.timeout_factor * report["baseline"][profile]["seconds"]
        with injected(root, mutant):
            return run_suite(
                root,
                profile,
                args.workers,
                timeout,
                stop_requested=stop_requested,
                lock_fd=lock_fd,
            )

    for profile in ("quick", "full"):
        if profile not in report["baseline"]:
            print(f"Timing clean {profile} baseline", flush=True)
            report["baseline"][profile] = run_suite(
                root,
                profile,
                args.workers,
                args.baseline_timeout,
                stop_requested=stop_requested,
                lock_fd=lock_fd,
                baseline=True,
            )
            checkpoint()

    rows: list[dict[str, Any]] = report["mutants"]
    for index, (mutant, row) in enumerate(zip(mutants, rows), 1):
        if "quick" not in row:
            row["quick"] = execute("quick", mutant)
            checkpoint()
            print(f"Quick {index}/{len(rows)} {row['quick']['outcome']}", flush=True)

    quick_killed = [index for index, row in enumerate(rows) if was_killed(row["quick"])]
    audited = random.Random(args.seed + 1).sample(
        quick_killed, min(args.audit, len(quick_killed))
    )
    report["audit_indices"] = audited
    for index in audited:
        if "full" not in rows[index]:
            rows[index]["full"] = execute("full", mutants[index])
            checkpoint()
            print(
                f"Full audit {index + 1}/{len(rows)} {rows[index]['full']['outcome']}",
                flush=True,
            )
    mismatches = [index for index in audited if not was_killed(rows[index]["full"])]
    report["audit_mismatches"] = mismatches

    for index, (mutant, row) in enumerate(zip(mutants, rows), 1):
        if "full" in row:
            continue
        if not mismatches and was_killed(row["quick"]):
            row["full"] = {"outcome": "killed", "inferred": True}
        else:
            row["full"] = execute("full", mutant)
            print(f"Full {index}/{len(rows)} {row['full']['outcome']}", flush=True)
        checkpoint()

    report.update(summarize(report))
    report["mutation_seconds"] = round(
        previous
        + time.monotonic()
        - started
        - sum(run["seconds"] for run in report["baseline"].values()),
        3,
    )
    checkpoint()
    print(json.dumps(report["rates"], indent=2))


def main() -> None:
    """Parse the experiment settings and hold one machine-local repository lock."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--revision", default="HEAD")
    parser.add_argument("--seed", type=int, default=1985)
    parser.add_argument("--sample-size", type=int, default=385)
    parser.add_argument("--audit", type=int, default=30)
    parser.add_argument("-n", "--workers", type=int, default=4, choices=range(9))
    parser.add_argument("--timeout-factor", type=float, default=3.0)
    parser.add_argument("--baseline-timeout", type=float, default=7200.0)
    args = parser.parse_args()
    if (
        min(args.sample_size, args.audit) < 1
        or args.timeout_factor <= 1
        or args.baseline_timeout <= 0
    ):
        parser.error(
            "use positive sample, audit and baseline timeout, and timeout factor > 1"
        )
    args.report = args.report.resolve()
    revision = git(ROOT, "rev-parse", "--verify", f"{args.revision}^{{commit}}")
    common = (ROOT / git(ROOT, "rev-parse", "--git-common-dir")).resolve()
    import fcntl

    with (common / "orcapod-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with terminate_on_sigterm() as stop_requested, checkout(revision) as root:
            measure(root, args, revision, stop_requested, lock.fileno())
            if stop_requested():
                raise SystemExit(128 + signal.SIGTERM)


if __name__ == "__main__":
    main()
