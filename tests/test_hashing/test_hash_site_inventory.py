"""Every hash site the library reaches is in the inventory (ITL-1154).

``docs/reference/hashing.md`` ("Hash site inventory") lists every library call site that
produces a digest or reads one, with its class. This test runs the trace
(``hash_site_trace.py``) over every golden case and the sites no golden case reaches, in a
fresh process, and fails when a call site it sees is not listed: a new hash site must be
added to the table with its class.
"""

from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
REFERENCE = PROJECT_ROOT / "docs" / "reference" / "hashing.md"
SITE = re.compile(r"`([\w/]+\.py:[\w.<>]+)`")


@pytest.mark.parametrize(
    "path",
    [
        "docs/concepts/sources.md",
        "docs/reference/hashing.md",
        "CLAUDE.md",
        ".zed/rules",
    ],
)
def test_source_version_guidance_documents_provisional_derived_exception(
    path: str,
) -> None:
    """The approved fold changes record IDs under the same provisional source version."""
    guidance = (PROJECT_ROOT / path).read_text(encoding="utf-8").replace("`", "")
    assert (
        "The provisional DerivedSource is an exception. It retains derived_v1 "
        "when its default record IDs move from positional IDs to folded upstream lineage"
    ) in " ".join(guidance.split())


@pytest.mark.parametrize(
    "path", ["docs/concepts/sources.md", "docs/concepts/identity.md"]
)
def test_named_root_source_identity_guidance_uses_qualified_id(path: str) -> None:
    """The qualified ID already gives the kind and version of a named root source."""
    guidance = " ".join((PROJECT_ROOT / path).read_text(encoding="utf-8").split())
    assert "(full source id, Arrow schema identity, key columns)" in guidance


def test_named_root_source_recipe_links_to_derived_identity_extensions() -> None:
    guidance = (PROJECT_ROOT / "docs/concepts/sources.md").read_text(encoding="utf-8")
    paragraphs = guidance.split("\n\n")
    (recipe,) = [
        " ".join(paragraph.split())
        for paragraph in paragraphs
        if "(full source id, Arrow schema identity, key columns)" in paragraph
    ]
    assert "base content hash recipe" in recipe
    assert "](#derivedsource)" in recipe
    assert "tag-copy mapping and record-ID policy" in recipe


def test_saved_derived_source_name_validator_documents_job_exception() -> None:
    from orcapod.core.sources import DerivedSource

    docstring = " ".join((DerivedSource.require_saved_source_id.__doc__ or "").split())
    assert "job-backed" in docstring
    assert "``source_name=None``" in docstring
    assert "``source_name_given=False``" in docstring
    assert "no embedded ``origin``" in docstring
    assert "``from_config`` reopens the job node from its ``stored_node`` locator" in (
        docstring
    )
    assert (
        "Without the locator, the config still passes name validation but cannot be rebuilt"
        in docstring
    )
    assert (
        "``PipelineJob.load`` checks names before it attempts to rebuild" in docstring
    )


def test_tagged_derived_source_identity_table_documents_policy_markers() -> None:
    """The identity table lists both record-id policy markers and what adds each."""
    identity_table = (
        REFERENCE.read_text(encoding="utf-8")
        .split("### 1a. ", 1)[1]
        .split("### 1b. ", 1)[0]
    )
    (row,) = [
        line
        for line in identity_table.splitlines()
        if line.startswith("| `DerivedSource` with `tags_as_data` |")
    ]
    recipe = row.split("|")[2]
    assert '("record_id_policy", "position")' in recipe
    assert "record_id_columns=()" in recipe
    assert '("record_id_policy", "lineage_fold")' in recipe
    (plain,) = [
        line
        for line in identity_table.splitlines()
        if line.startswith("| `DerivedSource` over stored job records |")
    ]
    assert '("record_id_policy", "lineage_fold")' in plain.split("|")[2]


def test_derived_source_docstring_documents_policy_markers() -> None:
    """The class docstring gives the tagged form's identity as the reference table does."""
    from orcapod.core.sources import DerivedSource

    docstring = " ".join((DerivedSource.__doc__ or "").split())
    assert (
        'the default lineage fold appends ``("record_id_policy", "lineage_fold")`` '
        'and explicit ``record_id_columns=()`` appends ``("record_id_policy", '
        '"position")``'
    ) in docstring


def test_job_guide_says_which_stored_records_a_derived_source_reads() -> None:
    """``stored_source()`` reads the latest record per lineage, not every stored record."""
    guide = (PROJECT_ROOT / "docs" / "concepts" / "pipeline-job.md").read_text(
        encoding="utf-8"
    )
    (entry,) = [
        part for part in guide.split("\n- ") if part.startswith("**`stored_source()`**")
    ]
    entry = " ".join(entry.split())
    assert "the most recent readable stored record per input lineage" in entry
    assert "over the same stored records" not in entry


def _documented_sites() -> set[str]:
    """The call sites named in the inventory section of the hashing reference."""
    text = REFERENCE.read_text(encoding="utf-8")
    start = text.index("## Hash site inventory")
    end = text.index("\n## ", start + 1)
    return set(SITE.findall(text[start:end]))


def _subprocess_env() -> dict[str, str]:
    """The environment for a fresh interpreter: ``src`` on ``PYTHONPATH``.

    The child does not inherit pytest.ini's ``pythonpath = src``, so it is passed
    explicitly rather than relying on orcapod being installed.
    """
    env = dict(os.environ)
    src = str(PROJECT_ROOT / "src")
    env["PYTHONPATH"] = (
        os.pathsep.join([src, env["PYTHONPATH"]]) if env.get("PYTHONPATH") else src
    )
    return env


def _traced_sites() -> set[str]:
    """The library call sites the trace sees, from a fresh process."""
    result = subprocess.run(
        [sys.executable, "-m", "tests.test_hashing.hash_site_trace"],
        capture_output=True,
        text=True,
        check=True,
        cwd=PROJECT_ROOT,
        env=_subprocess_env(),
    )
    return set(json.loads(result.stdout))


_COMPREHENSIONS: dict[type[ast.AST], str] = {ast.GeneratorExp: "<genexpr>"}
"""Code blocks with a frame of their own. A list, set or dict comprehension is named
by the function it is written in (the trace names it so on Python 3.11 too)."""


def _qualified_names(tree: ast.Module) -> set[str]:
    """Every function's qualified name in a module, as ``__qualname__`` spells it.

    Nested functions get ``<locals>`` and lambdas ``<lambda>``, so a call site the trace
    records (``Class.method.<locals>.<lambda>``) is found by its whole name.
    """
    names: set[str] = set()

    def visit(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                visit(child, f"{prefix}{child.name}.")
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qualname = f"{prefix}{child.name}"
                names.add(qualname)
                visit(child, f"{qualname}.<locals>.")
            elif isinstance(child, ast.Lambda):
                names.add(f"{prefix}<lambda>")
                visit(child, prefix)
            elif type(child) in _COMPREHENSIONS:
                names.add(f"{prefix}{_COMPREHENSIONS[type(child)]}")
                visit(child, prefix)
            else:
                visit(child, prefix)

    visit(tree, "")
    return names


def test_every_traced_hash_site_is_in_the_inventory() -> None:
    """A call site that produces or reads a digest is listed, with its class."""
    traced = _traced_sites()
    assert len(traced) > 40, "the trace saw almost nothing; is it installed?"
    missing = sorted(traced - _documented_sites())
    assert not missing, (
        "hash sites missing from docs/reference/hashing.md 'Hash site inventory' "
        f"(add each with its class): {missing}"
    )


def test_every_documented_site_exists() -> None:
    """Each documented call site names a function or method the module defines."""
    stale: list[str] = []
    for site in sorted(_documented_sites()):
        path, qualname = site.split(":", 1)
        source = (PROJECT_ROOT / "src" / "orcapod" / path).read_text(encoding="utf-8")
        if qualname not in _qualified_names(ast.parse(source)):
            stale.append(site)
    assert not stale, f"documented hash sites that no longer exist: {stale}"


def test_documented_instance_ids_match_the_worked_example() -> None:
    """The Site 8 rows in the reference come from the runnable example."""
    result = subprocess.run(
        [sys.executable, "scripts/hash_audit_example.py"],
        capture_output=True,
        text=True,
        check=True,
        cwd=PROJECT_ROOT,
        env=_subprocess_env(),
    )
    actual = dict(
        re.findall(r"(\w+)\s+instance id \(hex\)\s+= '([0-9a-f]+)'", result.stdout)
    )
    documented = dict(
        re.findall(
            r"\| 8 \| `(\w+)` instance id \| `([0-9a-f]+)` \|",
            REFERENCE.read_text(encoding="utf-8"),
        )
    )
    assert set(actual) == {"alice", "bob"}
    assert documented == actual


_PERSISTENT_CACHERS = [
    ("hashing/hash_cachers.py", "SqliteHashCacher"),
    ("hashing/postgres_hash_cacher.py", "PostgresHashCacher"),
]


@pytest.mark.parametrize(("path", "class_name"), _PERSISTENT_CACHERS)
def test_persistent_file_cache_sites_are_in_the_inventory(
    path: str, class_name: str
) -> None:
    """Include both persistent backends even when no PostgreSQL server is running."""
    sites = _documented_sites()
    assert f"{path}:{class_name}.get" in sites
    assert f"{path}:{class_name}.put" in sites
    stored_values = (
        REFERENCE.read_text(encoding="utf-8")
        .split("### Stored values (labelled)", 1)[1]
        .split("\n### ", 1)[0]
    )
    assert f"{path}:{class_name}.put" in SITE.findall(stored_values)


@pytest.mark.parametrize(("path", "class_name"), _PERSISTENT_CACHERS)
def test_persistent_file_cache_docstrings_describe_canonical_writes(
    path: str, class_name: str
) -> None:
    """The cache format comes from validated fields, even for custom hash objects."""
    source = (PROJECT_ROOT / "src" / "orcapod" / path).read_text(encoding="utf-8")
    cls = next(
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.ClassDef) and node.name == class_name
    )
    doc = ast.get_docstring(cls)
    assert doc is not None
    assert 'b"sha256:"' in doc
    assert "validated digest" in doc
    assert "ContentHash.to_prefixed_digest()" not in doc


def test_shared_file_cache_encoding_is_in_the_inventory() -> None:
    """The stored-value inventory includes the parser and serializer shared by both DBs."""
    stored_values = (
        REFERENCE.read_text(encoding="utf-8")
        .split("### Stored values (labelled)", 1)[1]
        .split("\n### ", 1)[0]
    )
    sites = set(SITE.findall(stored_values))
    assert {
        "hashing/file_hashers.py:parse_stored_file_hash",
        "hashing/file_hashers.py:serialize_storable_file_hash",
    } <= sites


def test_in_memory_cache_write_is_in_the_inventory() -> None:
    """The repeated-write hash comparison also appears in the stored value table."""
    stored_values = (
        REFERENCE.read_text(encoding="utf-8")
        .split("### Stored values (labelled)", 1)[1]
        .split("\n### ", 1)[0]
    )
    site = "hashing/hash_cachers.py:InMemoryHashCacher.put"
    assert site in _documented_sites()
    assert site in SITE.findall(stored_values)


def test_directory_migration_names_the_required_algorithm_declaration() -> None:
    """Existing SHA-256 directory backend authors can find the migration step."""
    fragment = (PROJECT_ROOT / "changelog.d" / "ITL-1155.md").read_text(
        encoding="utf-8"
    )
    migration = fragment.split("### Breaking changes and migration", 1)[1].split(
        "\n### ", 1
    )[0]
    assert "DirectoryHasherProtocol" in migration
    assert '`algorithm = "sha256"`' in migration
