"""Check the keyed SpiralDB rename in release documentation."""

from __future__ import annotations

import runpy
from collections.abc import Callable
from pathlib import Path
from typing import cast

ROOT = Path(__file__).resolve().parents[2]


def test_rename_updates_release_guide_references() -> None:
    script = runpy.run_path(str(ROOT / "docs/dev/scripts/itl_1903/rename.py"))
    replace_text = cast("Callable[[str], str]", script["replace_text"])
    extra_text = cast("set[Path]", script["EXTRA_TEXT"])
    previous = (
        "`tests/test_databases/test_spiraldb_connector_"
        "integration.py`\n"
        "`spiraldb_connector"
        "._ignore_keyed_table_deprecation`"
    )
    expected = (
        "`tests/test_databases/test_spiraldb_keyed_connector_integration.py`\n"
        "`spiraldb_keyed.connector._ignore_keyed_table_deprecation`"
    )

    assert replace_text(previous) == expected
    assert replace_text(expected) == expected
    assert Path("RELEASING.md") in extra_text
    guide = (ROOT / "RELEASING.md").read_text(encoding="utf-8")
    assert all(reference in guide for reference in expected.splitlines())
