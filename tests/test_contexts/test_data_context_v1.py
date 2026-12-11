"""The default data context is ``std:v1:default``, and released manifests are frozen (ITL-944).

A data context version names one generation of hashing. ``released_manifests.json`` pins,
for each version, the sha256 of its manifest without the ``golden`` section (``null`` while
the manifest is open) and, under ``releases``, the digest of each library release's
revision in the manifest's golden history (ITL-946). A withdrawn release is recorded under
``withdrawn`` and freezes nothing: 0.3.0 was withdrawn on 2026-11-17, so v1 is open until
0.4.0 (ITL-1255). The rules of the golden history and its folder are stated in
``tests/test_hashing/golden/store.py``.
"""

from __future__ import annotations

import json
import shutil
from abc import ABC
from collections.abc import Callable
from dataclasses import replace
from importlib import resources
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

import orcapod
from orcapod import contexts
from orcapod.contexts.core import ContextValidationError
from orcapod.contexts.registry import JSONDataContextRegistry
from orcapod.hashing.arrow_hashers import StarfixArrowHasher
from orcapod.hashing.directory_hashers import DIRECTORY_HASH_LABEL
from orcapod.hashing.semantic_hashing.type_handler_registry import (
    PythonTypeHandlerRegistry,
)
from orcapod.protocols.hashing_protocols import ArrowHasherProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import ArrowTableSource
from orcapod.types import ContentHash, PathLike
from tests.test_hashing.golden import store
from tests.test_hashing.golden.generate_golden_hashes import main

CONTEXTS_DIR = Path(str(resources.files("orcapod.contexts")))
MANIFEST_DIR = CONTEXTS_DIR / "data"


class CustomFileHasher:
    """A configurable file hasher for testing manifest validation."""

    def __init__(self, algorithm: str) -> None:
        self.hash_algorithm: str = algorithm

    def hash_file(self, file_path: PathLike) -> ContentHash:
        """Return a hash under the configured label."""
        _ = file_path
        return ContentHash(self.hash_algorithm, b"\x00" * 16)


def test_context_refuses_a_custom_file_hasher_with_an_unsupported_label(
    tmp_path: Path,
) -> None:
    """A custom hasher declared in the manifest follows the built-in SHA-256 rule."""
    _ = shutil.copytree(MANIFEST_DIR / "schemas", tmp_path / "schemas")
    spec = _manifest("v1")
    spec["file_hasher"] = {
        "_class": f"{__name__}.CustomFileHasher",
        "_config": {"algorithm": "md5"},
    }
    _ = (tmp_path / "v1.json").write_text(json.dumps(spec))
    registry = JSONDataContextRegistry(contexts_dir=tmp_path)

    with pytest.raises(
        ContextValidationError, match="Unsupported file hash algorithm 'md5'"
    ):
        _ = registry.get_context()


class CustomDirectoryHasher:
    """A custom directory hasher that accepts any algorithm setting."""

    def __init__(self, algorithm: str = "md5", *, report_algorithm: bool) -> None:
        if report_algorithm:
            self.algorithm: str = algorithm

    def hash_directory(
        self, directory_path: PathLike, ignore: object = None
    ) -> ContentHash:
        """Stand in for an implementation using the configured algorithm."""
        return ContentHash("md5", b"\x00" * 16)


@pytest.mark.parametrize(
    "config",
    [{"algorithm": "md5", "report_algorithm": False}, {"report_algorithm": True}],
    ids=["declared", "advertised"],
)
def test_context_refuses_a_custom_directory_hasher_with_an_unsupported_algorithm(
    tmp_path: Path, config: dict[str, Any]
) -> None:
    _ = shutil.copytree(MANIFEST_DIR / "schemas", tmp_path / "schemas")
    spec = _manifest("v1")
    spec["directory_hasher"] = {
        "_class": f"{__name__}.CustomDirectoryHasher",
        "_config": config,
    }
    _ = (tmp_path / "v1.json").write_text(json.dumps(spec))
    registry = JSONDataContextRegistry(contexts_dir=tmp_path)

    with pytest.raises(ContextValidationError, match="directory_v1.*sha256.*'md5'"):
        _ = registry.get_context()


@pytest.mark.parametrize("report_algorithm", [True, False], ids=["md5", "missing"])
def test_directory_registration_refuses_an_unsupported_custom_hasher_at_use(
    tmp_path: Path, report_algorithm: bool
) -> None:
    """A hasher injected into the logical-type handler follows the SHA-256 rule."""
    _ = shutil.copytree(MANIFEST_DIR / "schemas", tmp_path / "schemas")
    _ = shutil.copyfile(MANIFEST_DIR / "v1.json", tmp_path / "v1.json")
    registrations = json.loads((CONTEXTS_DIR / "logical_types.json").read_text())
    for value_type, handler in registrations["value_handlers"]:
        if value_type["_type"] == "orcapod.logical_types.directory_type.Directory":
            handler["_config"]["directory_hasher"] = {
                "_class": f"{__name__}.CustomDirectoryHasher",
                "_config": {"report_algorithm": report_algorithm},
            }
            break
    registration_path = tmp_path / "schemas" / "registration.json"
    _ = registration_path.write_text(json.dumps(registrations))
    context = JSONDataContextRegistry(
        contexts_dir=tmp_path, logical_types_file=registration_path
    ).get_context()
    directory = tmp_path / "data"
    directory.mkdir()

    with pytest.raises(ValueError, match="directory_v1.*sha256"):
        _ = context.semantic_hasher.hash_object(orcapod.Directory(directory))


def _pins() -> dict[str, dict[str, Any]]:
    """The pin of each manifest, by version: ``{"manifest": ..., "releases": {...}}``,
    with ``"withdrawn": {...}`` when a release was withdrawn.
    """
    return json.loads((CONTEXTS_DIR / "released_manifests.json").read_text())


def _manifest_files() -> dict[str, Path]:
    """The manifest files shipped in the package, by version."""
    return {path.stem: path for path in sorted(MANIFEST_DIR.glob("*.json"))}


def _manifest(version: str) -> dict[str, Any]:
    """A shipped manifest as parsed JSON."""
    return json.loads(_manifest_files()[version].read_text())


def _history(version: str) -> list[dict[str, Any]]:
    """The golden history of a shipped manifest."""
    return _manifest(version)["golden"]["history"]


def test_default_data_context_is_v1() -> None:
    """The default data context has key ``std:v1:default`` and version ``v1``."""
    assert contexts.get_default_context_key() == "std:v1:default"
    assert contexts.get_default_context().version == "v1"


def test_v1_resolves_by_version_and_by_key() -> None:
    """Both ``v1`` and ``std:v1:default`` resolve to the default context object."""
    default = contexts.get_default_context()
    assert contexts.resolve_context("v1") is default
    assert contexts.resolve_context("std:v1:default") is default


def test_every_manifest_is_listed() -> None:
    """The pinned versions are exactly the versions that have a manifest file."""
    assert set(_pins()) == set(_manifest_files())


@pytest.mark.parametrize("version", sorted(_pins()))
def test_a_pinned_manifest_is_unchanged(version: str) -> None:
    """A pinned manifest without its golden section still has the pinned sha256."""
    pinned = _pins()[version]["manifest"]
    if pinned is None:
        return
    assert store.fixed_manifest_digest(_manifest(version)) == pinned, (
        f"The released data context manifest {version}.json was edited. A released "
        "manifest is frozen: a change to hashing needs a new data context version with "
        "its own manifest file."
    )


def test_only_the_default_manifest_is_open() -> None:
    """At most one manifest has no pinned sha256, and it is the default version's."""
    open_versions = [v for v, pin in _pins().items() if pin["manifest"] is None]
    assert open_versions in ([], [contexts.get_default_context().version])


def test_a_final_release_has_its_releases_line_and_a_pinned_manifest() -> None:
    """A final release (not dev, rc or local) is recorded in the pins of its context."""
    pin = _pins()[contexts.get_default_context().version]
    assert store.final_release_problems(pin, orcapod.__version__) == []


# ---------------------------------------------------------------------------
# The golden history (ITL-946)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version", sorted(_pins()))
def test_the_golden_history_chain_recomputes(version: str) -> None:
    """Each revision's digest recomputes and names the revision before it."""
    assert store.history_problems(_history(version)) == []


@pytest.mark.parametrize("version", sorted(_pins()))
def test_every_golden_file_is_listed_once_with_its_hash(version: str) -> None:
    """Every listed file exists with its sha256; every file is listed by one revision."""
    manifest = _manifest(version)
    folder = store.golden_folder(store.PROJECT_ROOT, manifest)
    assert store.folder_problems(manifest["golden"]["history"], folder) == []


@pytest.mark.parametrize("version", sorted(_pins()))
def test_the_pins_agree_with_the_golden_history(version: str) -> None:
    """Each pinned release is a release revision with that version and digest, and the
    reverse; ``released_in`` is set exactly when the manifest is pinned.
    """
    manifest = _manifest(version)
    problems = store.pin_problems(
        manifest, _pins()[version], manifest["golden"]["history"]
    )
    assert problems == []


# ---------------------------------------------------------------------------
# 0.3.0 is withdrawn: v1 is open until 0.4.0 (developer, November 17, 2026; ITL-1255)
# ---------------------------------------------------------------------------


def test_0_3_0_is_recorded_as_withdrawn_with_the_pins_it_shipped() -> None:
    """The record keeps the date, the reason and the exact pins 0.3.0 shipped."""
    withdrawn = _pins()["v1"]["withdrawn"]
    assert list(withdrawn) == ["0.3.0"]
    record = withdrawn["0.3.0"]
    assert record["date"] == "2026-11-17"
    assert "0.4.0" in record["reason"]
    assert record["manifest"] == (
        "18e7c15a446014b3e6a3178bb5daf331774f8a5214006bec40fc80442c08da09"
    )
    assert record["revision"] == (
        "6cdd29cdc6fa98df322931e2ab0ff9df151fdb47d3381adecd9f58fd55d2fb22"
    )


def test_the_withdrawn_0_3_0_freezes_nothing() -> None:
    """0.3.0 is neither a releases line nor a release revision of v1.

    Until the next release v1 is open: no manifest pin, no releases line, no release
    revision. The release step of 0.4.0 (or of any version published before it) freezes v1
    again and keeps this test passing.
    """
    pin = _pins()["v1"]
    history = _history("v1")
    assert "0.3.0" not in pin["releases"]
    assert "0.3.0" not in [revision["release"] for revision in history]
    assert _manifest("v1")["released_in"] != "0.3.0"
    if not pin["releases"]:
        assert pin["manifest"] is None
        assert _manifest("v1")["released_in"] is None
        assert [revision["release"] for revision in history] == [None] * len(history)
        assert store.released_files(history) == set()


def test_releasing_after_the_withdrawal_keeps_the_record(tmp_path: Path) -> None:
    """The release step on a copy of the repository tree freezes v1 and keeps the record."""
    store.copy_tree(store.PROJECT_ROOT, tmp_path, "v1")
    withdrawn = _pins()["v1"]["withdrawn"]
    released = set(_pins()["v1"]["releases"])
    next_release = "99.0.0"
    main(["--root", str(tmp_path), "--release", next_release])
    pin = store.read_json(store.pins_path(tmp_path))["v1"]
    assert set(pin["releases"]) == {*released, next_release}
    assert pin["manifest"] is not None
    assert pin["withdrawn"] == withdrawn
    assert store.tree_problems(tmp_path, "v1") == []


# ---------------------------------------------------------------------------
# The contents of the manifest (ITL-938 design document, section 7.4)
# ---------------------------------------------------------------------------


def _v1() -> dict[str, object]:
    """The v1 manifest as parsed JSON."""
    return json.loads((MANIFEST_DIR / "v1.json").read_text())


def test_v1_follows_the_pre_v1_data_context() -> None:
    """The v1 manifest names ``std:v0.1:default`` as its previous context."""
    assert _v1()["previous"] == "std:v0.1:default"


def test_v1_names_its_definitions_libraries_and_changes() -> None:
    """The v1 manifest has named definitions, the hashing libraries, and changes that
    each refer to a definition.
    """
    manifest = _v1()
    definitions = manifest["definitions"]
    assert isinstance(definitions, dict) and definitions
    assert all(isinstance(name, str) and name for name in definitions.values())
    libraries = manifest["libraries"]
    assert isinstance(libraries, dict)
    assert {"starfix", "pyarrow", "polars"} <= set(libraries)
    changes = manifest["changes"]
    assert isinstance(changes, list) and changes
    for change in changes:
        assert change["definition"] in definitions or change["definition"] in (
            "arrow_hasher",
            "semantic_hasher",
        )


def test_v1_lists_no_logical_types() -> None:
    """Logical types are outside the data context version: registering one edits no manifest."""
    text = (MANIFEST_DIR / "v1.json").read_text()
    assert "orcapod.logical_types" not in text
    for name in ("numpy", "pandas", "uuid.UUID"):
        assert name not in text


def test_logical_type_registration_is_unchanged_by_the_move() -> None:
    """The default context registers exactly what the single file registered before.

    The Polars value types were added afterwards (ITL-578), and ``OrcapodTable`` (a table
    Orcapod built, hashed under the float rule; ITL-1179), and references to SpiralDB
    entries (ITL-1789).
    """
    context = contexts.create_registry().get_context()
    handlers = context.semantic_hasher.type_handler_registry
    assert isinstance(handlers, PythonTypeHandlerRegistry)
    assert sorted(
        f"{t.__module__}.{t.__qualname__}={type(handlers.get_handler_for_type(t)).__name__}"
        for t in handlers.registered_types()
    ) == [
        "builtins.builtin_function_or_method=FunctionHandler",
        "builtins.bytearray=BytesHandler",
        "builtins.bytes=BytesHandler",
        "builtins.function=FunctionHandler",
        "builtins.method=FunctionHandler",
        "builtins.type=TypeObjectHandler",
        "numpy.ndarray=NumpyArrayHandler",
        "orcapod.hashing.orcapod_table.OrcapodTable=OrcapodTableHandler",
        "orcapod.logical_types.directory_type.Directory=DirectoryHandler",
        "orcapod.logical_types.file_type.File=FileHandler",
        "orcapod.logical_types.spiraldb_entry_type.SpiralDBEntry=SpiralDBEntryHandler",
        "orcapod.types.Schema=SchemaHandler",
        "pandas.core.frame.DataFrame=PandasDataFrameHandler",
        "pandas.core.series.Series=PandasSeriesHandler",
        "polars.dataframe.frame.DataFrame=PolarsDataFrameHandler",
        "polars.expr.expr.Expr=PolarsExprHandler",
        "polars.series.series.Series=PolarsSeriesHandler",
        "pyarrow.lib.RecordBatch=ArrowTableHandler",
        "pyarrow.lib.Table=ArrowTableHandler",
        "types.GenericAlias=GenericAliasHandler",
        "types.UnionType=UnionTypeHandler",
        "typing._GenericAlias=GenericAliasHandler",
        "typing._SpecialForm=SpecialFormHandler",
        "uuid.UUID=UUIDHandler",
    ]
    # The logical type registry has no public listing; this test is about what it holds.
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    registry = converter._logical_type_registry
    assert registry is not None
    assert sorted(registry._by_logical_name) == [
        "orcapod.directory",
        "orcapod.file",
        "orcapod.numpy.ndarray",
        "orcapod.pandas.dataframe",
        "orcapod.pandas.series",
        "orcapod.path",
        "orcapod.polars.dataframe",
        "orcapod.polars.series",
        "orcapod.spiraldb.entry",
        "orcapod.upath",
        "orcapod.uuid",
    ]
    assert sorted(registry._category_factories) == [
        "list",
        "orcapod.dataclass",
        "orcapod.pydantic",
        "orcapod.structural",
        "set",
    ]
    assert sorted(
        f"{t.__module__}.{t.__qualname__}" for t in registry._python_class_factories
    ) == ["builtins.object", "pydantic.main.BaseModel"]


# ---------------------------------------------------------------------------
# The data context of Orcapod before v0.3 is not shipped
# ---------------------------------------------------------------------------


def test_only_the_v1_manifest_is_shipped() -> None:
    """The only manifest file and the only available context are ``v1``."""
    assert sorted(_manifest_files()) == ["v1"]
    assert contexts.get_available_contexts() == ["v1"]


@pytest.mark.parametrize("name", ["std:v0.1:default", "v0.1"])
def test_the_pre_v1_data_context_does_not_resolve(name: str) -> None:
    """Resolving the pre-v1 context raises an error naming it, v0.3 and ``orcapod-
    sanctuary``.
    """
    with pytest.raises(contexts.ContextResolutionError) as info:
        _ = contexts.resolve_context(name)
    message = str(info.value)
    assert "std:v0.1:default" in message
    assert "before v0.3" in message
    assert "orcapod-sanctuary" in message


@pytest.mark.parametrize("name", ["custom:v1:production", "std:v1:fast"])
def test_a_full_key_that_is_not_the_manifests_key_does_not_resolve(name: str) -> None:
    """Only the version part of a key selects the manifest; the whole key must match it."""
    with pytest.raises(contexts.ContextResolutionError) as info:
        _ = contexts.resolve_context(name)
    assert name in str(info.value)
    assert "std:v1:default" in str(info.value)


class _HasherWithoutSchemaHash:
    """An Arrow hasher that hashes tables only (ArrowHasherProtocol before ITL-640)."""

    hasher_id = "custom_v1"

    def hash_table(self, table: object) -> object:
        raise NotImplementedError


def test_a_context_refuses_an_arrow_hasher_without_hash_schema() -> None:
    """Every schema in an identity is hashed by ``hash_schema``: checked at creation."""
    from orcapod.contexts import get_default_context
    from orcapod.contexts.core import ContextValidationError, DataContext

    default = get_default_context()
    with pytest.raises(
        ContextValidationError,
        match="_HasherWithoutSchemaHash has no hash_schema method",
    ):
        DataContext(
            context_key="custom:v1",
            version="v1",
            description="a hasher without hash_schema",
            type_converter=default.type_converter,
            arrow_hasher=_HasherWithoutSchemaHash(),  # pyright: ignore[reportArgumentType]  # the class under test lacks a protocol member
            semantic_hasher=default.semantic_hasher,
        )
    # The default hasher has it.
    rebuilt = DataContext(
        context_key=default.context_key,
        version=default.version,
        description=default.description,
        type_converter=default.type_converter,
        arrow_hasher=default.arrow_hasher,
        semantic_hasher=default.semantic_hasher,
    )
    assert rebuilt.arrow_hasher is default.arrow_hasher


def test_a_context_requires_arrow_hash_input_validation() -> None:
    default = contexts.get_default_context()
    hasher = default.arrow_hasher
    without_validation = SimpleNamespace(
        hasher_id=hasher.hasher_id,
        hash_schema=hasher.hash_schema,
        hash_table=hasher.hash_table,
        hash_table_ordered=hasher.hash_table_ordered,
        hash_table_strict=hasher.hash_table_strict,
    )
    assert isinstance(
        without_validation.hash_table(pa.table({"value": [1]})), ContentHash
    )
    with pytest.raises(
        ContextValidationError,
        match=r"SimpleNamespace has no callable validate_table_for_hashing method.*Implement it",
    ):
        replace(
            default,
            arrow_hasher=without_validation,  # pyright: ignore[reportArgumentType]  # invalid hasher under test
        )


def test_an_explicit_arrow_hasher_subclass_must_implement_validation() -> None:
    class LegacyHasher(ArrowHasherProtocol, ABC):
        pass

    with pytest.raises(TypeError, match="abstract method.*validate_table_for_hashing"):
        LegacyHasher()  # pyright: ignore[reportAbstractUsage]  # legacy subclass under test


class _NoBinaryArrowHasher(StarfixArrowHasher):
    """A custom hasher whose table inputs may not carry binary fields."""

    @staticmethod
    def _require_supported_columns(schema: pa.Schema) -> None:
        for field in schema:
            if pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type):
                raise ValueError(
                    f"custom Arrow hasher refuses binary column {field.name!r}"
                )

    def hash_table(self, table: pa.Table | pa.RecordBatch) -> ContentHash:
        self._require_supported_columns(table.schema)
        return super().hash_table(table)

    def validate_table_for_hashing(self, table: pa.Table) -> Callable[[], ContentHash]:
        self._require_supported_columns(table.schema)
        return super().validate_table_for_hashing(table)


@pytest.mark.parametrize("source_id", [None, "sample"], ids=["default", "named"])
def test_source_construction_preserves_a_custom_arrow_hasher_refusal(
    source_id: str | None,
) -> None:
    default = contexts.get_default_context()
    converter = default.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    context = replace(
        default, arrow_hasher=_NoBinaryArrowHasher(converter, default.semantic_hasher)
    )
    good = pa.table(
        {"site": ["a", "b"], "trial": [1, 2], "value": [10, 20], "payload": ["x", "y"]}
    )
    source = ArrowTableSource(
        good,
        tag_columns=["site", "trial"],
        tag_only_columns=True,
        source_id=source_id,
        data_context=context,
    )
    assert source.as_table().num_rows == 2

    bad = good.set_column(3, "payload", pa.array([b"x", b"y"], pa.large_binary()))
    with pytest.raises(
        ValueError, match="custom Arrow hasher refuses binary column 'payload'"
    ):
        ArrowTableSource(
            bad,
            tag_columns=["site", "trial"],
            tag_only_columns=True,
            source_id=source_id,
            data_context=context,
        )


class FixedLabelFileHasher(CustomFileHasher):
    """A custom hasher whose declaration hides its constructor argument."""

    def __init__(self, algorithm: str) -> None:
        self.algorithm = algorithm
        super().__init__("sha256")


def test_context_refuses_an_md5_setting_with_a_sha256_declaration(
    tmp_path: Path,
) -> None:
    """Validate the explicit setting before building the component."""
    _ = shutil.copytree(MANIFEST_DIR / "schemas", tmp_path / "schemas")
    spec = _manifest("v1")
    spec["file_hasher"] = {
        "_class": f"{__name__}.FixedLabelFileHasher",
        "_config": {"algorithm": "md5"},
    }
    _ = (tmp_path / "v1.json").write_text(json.dumps(spec))
    with pytest.raises(
        ContextValidationError, match="Unsupported file hash algorithm 'md5'"
    ):
        _ = JSONDataContextRegistry(contexts_dir=tmp_path).get_context()


class RawDirectoryHandler(CustomDirectoryHasher):
    """A directory backend that also implements the generic handler interface."""

    HASH_LABEL = DIRECTORY_HASH_LABEL

    def handle(self, obj: orcapod.Directory, hasher: object) -> ContentHash:
        return self.hash_directory(obj)


def test_directory_registration_cannot_bypass_verification_with_handle(
    tmp_path: Path,
) -> None:
    """The generic handler method cannot bypass directory hash verification."""
    _ = shutil.copytree(MANIFEST_DIR / "schemas", tmp_path / "schemas")
    _ = shutil.copyfile(MANIFEST_DIR / "v1.json", tmp_path / "v1.json")
    registrations = json.loads((CONTEXTS_DIR / "logical_types.json").read_text())
    for pair in registrations["value_handlers"]:
        if pair[0]["_type"] == "orcapod.logical_types.directory_type.Directory":
            pair[1] = {
                "_class": f"{__name__}.RawDirectoryHandler",
                "_config": {"report_algorithm": True},
            }
            break
    registration_path = tmp_path / "schemas" / "registration.json"
    _ = registration_path.write_text(json.dumps(registrations))
    context = JSONDataContextRegistry(
        contexts_dir=tmp_path, logical_types_file=registration_path
    ).get_context()

    with pytest.raises(ValueError, match="directory_v1.*sha256.*'md5'"):
        _ = context.semantic_hasher.hash_object(orcapod.Directory(tmp_path))
