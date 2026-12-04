"""Apply the keyed SpiralDB rename from a checkout, including after a merge.

Run with `uv run python docs/dev/scripts/itl_1903/rename.py` and review the diff.
Run Ruff's import and format checks after applying it. Re-running the script
leaves previously renamed files alone and updates references added upstream.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

DATABASES = Path("src/orcapod/databases")
KEYED_MODULES = {
    "spiraldb_connector": "connector",
    "spiraldb_nullability": "nullability",
    "spiraldb_schema_table": "schema_table",
    "spiraldb_sign_in": "sign_in",
    "spiraldb_tables": "tables",
    "spiraldb_writable_registry": "writable_registry",
    "spiraldb_write_scope": "write_scope",
    "spiral_database_identity": "identity",
}
# The lease may be deleted upstream. Its successor and the shared codec also
# retain their generic module paths.
GENERIC_MODULES = ("spiral_database_codec", "spiraldb_lease", "write_lock")
MOVES = {
    **{
        DATABASES / f"{old}.py": DATABASES / "spiraldb_keyed" / f"{new}.py"
        for old, new in KEYED_MODULES.items()
    },
    Path("docs/concepts/spiraldb-database.md"): Path(
        "docs/concepts/spiraldb-keyed-database.md"
    ),
    Path("tests/test_databases/test_spiraldb_connector_integration.py"): Path(
        "tests/test_databases/test_spiraldb_keyed_connector_integration.py"
    ),
}
TEXT_ROOTS = {"src", "tests", "scripts", "docs", "changelog.d"}
TEXT_SUFFIXES = {".py", ".md"}
EXTRA_TEXT = {
    Path(".github/workflows/run-tests.yml"),
    Path("site/astro.config.mjs"),
    Path("CLAUDE.md"),
    Path("RELEASING.md"),
    Path(".zed/rules"),
}
LEGACY_CONNECTOR_REFERENCES = (
    "orcapod.databases.spiraldb_connector",
    "SpiralDBConnector",
)
LEGACY_GUIDE_REFERENCES = ("'/concepts/spiraldb-database':",)
# The cross-version dry run and the old guide redirect still use these names.
PRESERVED_REFERENCES = {
    Path("scripts/migrate_spiral_schemas.py"): LEGACY_CONNECTOR_REFERENCES,
    Path("tests/test_databases/test_migrate_spiral_schemas.py"): (
        LEGACY_CONNECTOR_REFERENCES
    ),
    Path("site/astro.config.mjs"): LEGACY_GUIDE_REFERENCES,
    Path("tests/test_docs/test_site_content.py"): LEGACY_GUIDE_REFERENCES,
}
BASELINE = Path(".basedpyright/baseline.json")
SCRIPT_DIR = Path("docs/dev/scripts/itl_1903")
RENAME_FRAGMENT = Path("changelog.d/ITL-1903.md")
REPLACEMENTS = (
    ("SpiralDBConnector", "SpiralDBKeyedConnector"),
    ('"connector_type": "spiraldb"', '"connector_type": "spiraldb_keyed"'),
    ('"postgresql", "spiraldb")', '"postgresql", "spiraldb_keyed")'),
    ('``"postgresql"``, ``"spiraldb"``', '``"postgresql"``, ``"spiraldb_keyed"``'),
    ('``"postgresql"`` or ``"spiraldb"``', '``"postgresql"`` or ``"spiraldb_keyed"``'),
    (
        'connector_type`` is not ``"spiraldb"``',
        'connector_type`` is not ``"spiraldb_keyed"``',
    ),
    (
        'config.get("connector_type") != "spiraldb"',
        'config.get("connector_type") != "spiraldb_keyed"',
    ),
    ("Expected connector_type 'spiraldb'", "Expected connector_type 'spiraldb_keyed'"),
    (
        'saved_connector_kind(config) != "spiraldb"',
        'saved_connector_kind(config) != "spiraldb_keyed"',
    ),
    ("# SpiralDB as a Job's", "# Keyed SpiralDB as a Job's"),
    ("[SpiralDB as a Job's", "[Keyed SpiralDB as a Job's"),
    (r"page('SpiralDB as a Job\'s", r"page('Keyed SpiralDB as a Job\'s"),
    ("spiraldb-database", "spiraldb-keyed-database"),
    (
        "test_spiraldb_connector_integration.py",
        "test_spiraldb_keyed_connector_integration.py",
    ),
    (
        "tests.test_databases.test_spiraldb_connector_integration",
        "tests.test_databases.test_spiraldb_keyed_connector_integration",
    ),
    ("from .spiraldb_connector import ", "from .spiraldb_keyed.connector import "),
    (
        "from orcapod.databases import SpiralDBKeyedConnector, spiraldb_connector",
        "from orcapod.databases import SpiralDBKeyedConnector\n"
        "from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector",
    ),
    (
        "from orcapod.databases import ConnectorArrowDatabase, spiraldb_connector",
        "from orcapod.databases import ConnectorArrowDatabase\n"
        "from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector",
    ),
    (
        "from orcapod.databases import spiraldb_connector, spiraldb_lease",
        "from orcapod.databases import spiraldb_lease\n"
        "from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector",
    ),
    (
        "from orcapod.databases import spiraldb_lease, spiraldb_write_scope",
        "from orcapod.databases import spiraldb_lease\n"
        "from orcapod.databases.spiraldb_keyed import write_scope as spiraldb_write_scope",
    ),
    (
        "    spiraldb_connector,\n"
        "    spiraldb_lease,\n"
        "    spiraldb_writable_registry,\n"
        "    spiraldb_write_scope,\n"
        ")",
        "    spiraldb_lease,\n"
        ")\n"
        "from orcapod.databases.spiraldb_keyed import (\n"
        "    connector as spiraldb_connector,\n"
        "    writable_registry as spiraldb_writable_registry,\n"
        "    write_scope as spiraldb_write_scope,\n"
        ")",
    ),
)


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, stdout=subprocess.PIPE, text=True
    ).stdout


def move_files() -> None:
    for old, new in MOVES.items():
        if old.exists() == new.exists():
            raise SystemExit(f"Expected exactly one of {old} and {new} to exist.")
    for old, new in MOVES.items():
        if old.exists():
            new.parent.mkdir(parents=True, exist_ok=True)
            git("mv", "--", str(old), str(new))


def replace_text(text: str) -> str:
    for old, new in REPLACEMENTS:
        text = text.replace(old, new)
    for old, new in KEYED_MODULES.items():
        text = text.replace(
            f"orcapod.databases.{old}", f"orcapod.databases.spiraldb_keyed.{new}"
        )
        text = text.replace(f"databases/{old}.py", f"databases/spiraldb_keyed/{new}.py")
        text = text.replace(
            f"from orcapod.databases import {old} as ",
            f"from orcapod.databases.spiraldb_keyed import {new} as ",
        )
        text = text.replace(
            f"from orcapod.databases import {old}\n",
            f"from orcapod.databases.spiraldb_keyed import {new} as {old}\n",
        )
        text = text.replace(
            f"from orcapod.databases import {old}  # noqa: E402  # after the skip\n",
            "from orcapod.databases.spiraldb_keyed import (  # noqa: E402  # after the skip\n"
            f"    {new} as {old},\n"
            ")\n",
        )
        text = re.sub(rf"(?<=`){old}\.py(?=`)", f"spiraldb_keyed/{new}.py", text)
        text = re.sub(rf"(?<=`){old}(?=[`\.])", f"spiraldb_keyed.{new}", text)
    text = re.sub(
        r"(?m)^from orcapod\.databases import \(\n(?P<imports>(?:    [\w ,]+\n)+)\)",
        replace_grouped_imports,
        text,
    )
    return text


def replace_file_text(path: Path, text: str) -> str:
    """Rename references in a file while keeping its intentional legacy literals."""
    if path not in PRESERVED_REFERENCES:
        return replace_text(text)
    literals = "|".join(map(re.escape, PRESERVED_REFERENCES[path]))
    parts = re.split(f"({literals})", text)
    # The captures are preserved verbatim and the intervening text is renamed.
    parts[::2] = map(replace_text, parts[::2])
    return "".join(parts)


def replace_grouped_imports(match: re.Match[str]) -> str:
    imports = match["imports"].splitlines()
    direct: list[str] = []
    keyed: list[str] = []
    for line in imports:
        name, _, alias = line.strip().removesuffix(",").partition(" as ")
        if name in KEYED_MODULES:
            keyed.append(f"    {KEYED_MODULES[name]} as {alias or name},")
        else:
            direct.append(line)
    if not keyed:
        return match[0]
    groups = []
    if direct:
        groups.append("from orcapod.databases import (\n" + "\n".join(direct) + "\n)")
    groups.append(
        "from orcapod.databases.spiraldb_keyed import (\n" + "\n".join(keyed) + "\n)"
    )
    return "\n".join(groups)


def main() -> None:
    os.chdir(Path(__file__).resolve().parents[4])
    move_files()
    package = DATABASES / "spiraldb_keyed" / "__init__.py"
    if not package.exists():
        package.write_text(
            '"""The keyed-table backend for SpiralDB."""\n', encoding="utf-8"
        )

    generic_paths = {DATABASES / f"{module}.py" for module in GENERIC_MODULES}
    for name in git("ls-files", "-z").split("\0"):
        if not name:
            continue
        path = Path(name)
        if path == BASELINE:
            original = path.read_text(encoding="utf-8")
            updated = original
            for old, new in MOVES.items():
                updated = updated.replace(f'"./{old}":', f'"./{new}":')
        elif path in EXTRA_TEXT or (
            path.parts[0] in TEXT_ROOTS
            and path.suffix in TEXT_SUFFIXES
            and not path.is_relative_to(SCRIPT_DIR)
            and not path.is_relative_to("tests/test_hashing/golden")
            and path != RENAME_FRAGMENT
            and (path not in generic_paths or path.exists())
        ):
            original = path.read_text(encoding="utf-8")
            updated = replace_file_text(path, original)
        else:
            continue
        if original != updated:
            path.write_text(updated, encoding="utf-8")


if __name__ == "__main__":
    main()
