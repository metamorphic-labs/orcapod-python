"""Check the keyed SpiralDB rename in release documentation."""

from __future__ import annotations

import runpy
from collections.abc import Callable
from importlib.util import find_spec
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


def test_rename_updates_dotted_test_module_references() -> None:
    script = runpy.run_path(str(ROOT / "docs/dev/scripts/itl_1903/rename.py"))
    replace_text = cast("Callable[[str], str]", script["replace_text"])
    old_module = "test_spiraldb_connector_integration"
    previous = f"import tests.test_databases.{old_module}"
    expected = "import tests.test_databases.test_spiraldb_keyed_connector_integration"

    assert replace_text(previous) == expected
    assert replace_text(expected) == expected


def test_rename_preserves_the_migration_fallback_and_guide_redirect() -> None:
    """Rerunning the rename keeps the old import and the old route where needed."""
    script = runpy.run_path(str(ROOT / "docs/dev/scripts/itl_1903/rename.py"))
    replace_file_text = cast("Callable[[Path, str], str]", script["replace_file_text"])
    for name in (
        "scripts/migrate_spiral_schemas.py",
        "tests/test_databases/test_migrate_spiral_schemas.py",
        "site/astro.config.mjs",
        "tests/test_docs/test_site_content.py",
    ):
        path = Path(name)
        original = (ROOT / path).read_text(encoding="utf-8")
        assert replace_file_text(path, original) == original


def test_developer_import_recipe_uses_an_existing_module() -> None:
    plan = ROOT / "docs/dev/plans/2026-06-23-pyspiral-upgrade-plt-1773.md"
    step = plan.read_text(encoding="utf-8").split(
        "Verify the file still imports cleanly", 1
    )[1]
    module = step.split('uv run python -c "import ', 1)[1].split('"', 1)[0]

    assert find_spec(module) is not None
