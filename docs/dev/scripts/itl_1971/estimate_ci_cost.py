"""Estimate a case budget from one timestamped, verbose pytest-xdist job log."""

import argparse
import hashlib
import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path

RESULT = re.compile(
    r"""
    (?P<started>\d{4}-\d\d-\d\dT\S+Z) [ ] \[(?P<worker>gw\d+)\] [ ]
    \[\s*\d+%\] [ ] (?:PASSED|FAILED|SKIPPED|XFAIL|XPASS|ERROR) [ ]
    (?P<node>tests/\S.*)$
    """,
    re.VERBOSE,
)
PROTECTED = {
    "tests/test_check_golden_tags.py",
    "tests/test_hashing/test_hash_label_rule.py",
    "tests/test_hashing/test_labelled_hash.py",
    "tests/test_hashing/test_type_annotation_golden.py",
}


class Arguments(argparse.Namespace):
    """Arguments supplied by the CI timing report command."""

    def __init__(self) -> None:
        super().__init__()
        self.job_log: Path = Path()


def main() -> None:
    """Count protected cases and estimate the cost of a representative case budget."""
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("job_log", type=Path)
    args = Arguments()
    _ = parser.parse_args(namespace=args)
    previous: dict[str, datetime] = {}
    hashing: list[float] = []
    docs: list[float] = []
    by_file: dict[str, dict[str, tuple[bytes, float]]] = defaultdict(dict)
    with args.job_log.open(encoding="utf-8") as log:
        for line in log:
            match = RESULT.search(line)
            if match is None:
                continue
            time = datetime.fromisoformat(match["started"].removesuffix("Z"))
            worker = match["worker"]
            duration = (time - previous.get(worker, time)).total_seconds()
            previous[worker] = time
            node = match["node"].strip()
            file, _, test = node.partition("::")
            if file in PROTECTED or file.startswith("tests/test_hashing/golden/"):
                hashing.append(duration)
                continue
            if file.startswith("tests/test_docs/"):
                docs.append(duration)
                continue
            name = test.split("[", 1)[0]
            rank = hashlib.sha256(node.encode()).digest()
            case = (rank, duration)
            if name not in by_file[file] or rank < by_file[file][name][0]:
                by_file[file][name] = case
    if not previous or not hashing:
        parser.error(
            "expected verbose, timestamped xdist results from one main test job"
        )
    print(f"Hash contract: {len(hashing)} results, {sum(hashing):.1f} worker-s")
    print(f"Docs tests: {len(docs)} results, {sum(docs):.1f} worker-s")
    for cap in (4, 8, 12):
        sample = [
            duration
            for tests in by_file.values()
            for _, duration in sorted(tests.values())[:cap]
        ]
        total = sum(docs) + sum(sample)
        cases = len(docs) + len(sample)
        workers = len(previous)
        timing = (
            f"{total:.1f} worker-s, {total / workers:.1f} s across {workers} workers"
        )
        print(f"{cap} functions/file: {cases} results, {timing}")


if __name__ == "__main__":
    main()
