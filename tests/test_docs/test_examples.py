"""Run standalone examples and check their displayed results."""

import subprocess
import sys
from pathlib import Path


def test_save_and_load_example_reads_saved_rows(tmp_path: Path) -> None:
    example = (
        Path(__file__).resolve().parents[2] / "examples" / "save_and_load_pipelines.py"
    )
    result = subprocess.run(
        [sys.executable, str(example)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert [line.split() for line in result.stdout.splitlines()[-3:]] == [
        ["id", "sum"],
        ["0", "0", "8"],
        ["1", "2", "21"],
    ]
