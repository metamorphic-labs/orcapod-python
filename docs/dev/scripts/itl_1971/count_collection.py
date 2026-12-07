"""Summarize pytest --collect-only -q logs as a TSV by file or test function."""

import argparse
import csv
import sys
from collections import Counter
from pathlib import Path


class Arguments(argparse.Namespace):
    """Arguments supplied by the collection report command."""

    def __init__(self) -> None:
        super().__init__()
        self.collections: list[Path] = []
        self.by_file: bool = False


def main() -> None:
    """Write one count per suite, file, and test function or method."""
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("collections", nargs="+", type=Path, metavar="LOG")
    _ = parser.add_argument("--by-file", action="store_true")
    args = Arguments()
    _ = parser.parse_args(namespace=args)
    writer = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    writer.writerow(("collection", "cases", "file" if args.by_file else "test"))
    for collection in args.collections:
        counts: Counter[str] = Counter()
        with collection.open(encoding="utf-8") as lines:
            for line in lines:
                item = line.rstrip().split("[", 1)[0]
                file, separator, _ = item.partition("::")
                if separator and file.startswith(("tests/", "test-specification/")):
                    counts[file if args.by_file else item] += 1
        if not counts:
            parser.error(f"no test node IDs found in {collection}")
        writer.writerow((collection.stem, counts.total(), "TOTAL"))
        for name, count in sorted(
            counts.items(), key=lambda entry: (-entry[1], entry[0])
        ):
            writer.writerow((collection.stem, count, name))


if __name__ == "__main__":
    main()
