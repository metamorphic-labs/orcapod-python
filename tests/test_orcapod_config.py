"""Tests for HashingConfig, DisplayConfig, OrcapodConfig, and load_config (PLT-964)."""

from __future__ import annotations

from collections import UserDict
from dataclasses import make_dataclass
from pathlib import Path
from typing import Any

import pytest


REMOVED_HASHING_FIELDS = ("system_tag_n_char", "schema_n_char", "path_n_char")


@pytest.mark.parametrize("key", REMOVED_HASHING_FIELDS)
def test_removed_hashing_constructor_field_is_refused(key: str) -> None:
    from orcapod.config import HashingConfig

    with pytest.raises(TypeError, match=key):
        HashingConfig(**{key: 6})


@pytest.mark.parametrize("key", REMOVED_HASHING_FIELDS)
@pytest.mark.parametrize("value", [6, 0, None])
def test_removed_hashing_subclass_field_is_refused(key: str, value: int | None) -> None:
    from orcapod.config import HashingConfig, OrcapodConfig

    legacy_type = make_dataclass(
        "LegacyHashingConfig", [(key, int | None)], bases=(HashingConfig,), frozen=True
    )
    with pytest.raises(ValueError, match=rf"hashing\.{key}"):
        OrcapodConfig(hashing=legacy_type(value))


@pytest.mark.parametrize("key", REMOVED_HASHING_FIELDS)
@pytest.mark.parametrize("value", [0, None])
@pytest.mark.parametrize("entry_point", ["constructor", "with_updates"])
def test_removed_programmatic_hashing_mapping_field_is_refused(
    key: str, value: int | None, entry_point: str
) -> None:
    from orcapod.config import DEFAULT_CONFIG, OrcapodConfig

    # Exercise a runtime input beyond the constructor's annotated HashingConfig.
    hashing: Any = UserDict({key: value})
    factory = (
        OrcapodConfig if entry_point == "constructor" else DEFAULT_CONFIG.with_updates
    )
    with pytest.raises(ValueError, match=rf"hashing\.{key}"):
        factory(hashing=hashing)


@pytest.mark.parametrize("key", REMOVED_HASHING_FIELDS)
@pytest.mark.parametrize("value", [6, 0, None])
def test_removed_hashing_mapping_field_is_refused(key: str, value: int | None) -> None:
    from orcapod.config import OrcapodConfig

    with pytest.raises(ValueError, match=rf"hashing\.{key}"):
        OrcapodConfig.from_dict({"hashing": {key: value}})


@pytest.mark.parametrize("key", REMOVED_HASHING_FIELDS)
@pytest.mark.parametrize(
    "toml",
    ["[hashing]\n{key} = 6\n", "[[hashing]]\n[[hashing]]\n{key} = 6\n"],
    ids=["table", "array-of-tables"],
)
def test_removed_hashing_toml_field_is_refused(key: str, toml: str, tmp_path) -> None:
    from orcapod.config import load_config

    project_cfg = tmp_path / "orcapod_config.toml"
    project_cfg.write_text(toml.format(key=key))
    with pytest.raises(ValueError, match=rf"hashing\.{key}"):
        load_config(project_cfg, tmp_path / "missing.toml")


class TestDisplayConfig:
    def test_defaults(self):
        from orcapod.config import DisplayConfig

        cfg = DisplayConfig()
        assert cfg.max_rows is None
        assert cfg.show_meta_columns is False
        assert cfg.show_source_columns is False
        assert cfg.show_system_tag_columns is False
        assert cfg.show_context_columns is False

    def test_is_frozen(self):
        import dataclasses

        import pytest

        from orcapod.config import DisplayConfig

        cfg = DisplayConfig()
        with pytest.raises(dataclasses.FrozenInstanceError):
            cfg.max_rows = 10  # type: ignore[misc]

    def test_merge_non_default_wins(self):
        from orcapod.config import DisplayConfig

        base = DisplayConfig()
        other = DisplayConfig(max_rows=100, show_source_columns=True)
        merged = base.merge(other)
        assert merged.max_rows == 100
        assert merged.show_source_columns is True
        assert merged.show_meta_columns is False  # unchanged

    def test_merge_default_does_not_override(self):
        from orcapod.config import DisplayConfig

        base = DisplayConfig(max_rows=50)
        other = DisplayConfig()  # all defaults
        merged = base.merge(other)
        assert merged.max_rows == 50  # base value preserved


class TestOrcapodConfig:
    def test_defaults(self):
        from orcapod.config import DisplayConfig, HashingConfig, OrcapodConfig

        cfg = OrcapodConfig()
        assert cfg.hashing == HashingConfig()
        assert cfg.display == DisplayConfig()

    def test_default_config_is_orcapod_config_instance(self):
        from orcapod.config import DEFAULT_CONFIG, OrcapodConfig

        assert isinstance(DEFAULT_CONFIG, OrcapodConfig)

    def test_with_updates_display_section(self):
        from orcapod.config import DisplayConfig, OrcapodConfig

        cfg = OrcapodConfig()
        updated = cfg.with_updates(display=DisplayConfig(max_rows=50))
        assert updated.display.max_rows == 50
        assert cfg.display.max_rows is None  # original unchanged

    def test_merge_display_non_default_wins(self):
        from orcapod.config import DisplayConfig, OrcapodConfig

        base = OrcapodConfig()
        other = OrcapodConfig(display=DisplayConfig(max_rows=100))
        merged = base.merge(other)
        assert merged.display.max_rows == 100

    def test_merge_type_error(self):
        import pytest

        from orcapod.config import OrcapodConfig

        cfg = OrcapodConfig()
        with pytest.raises(TypeError):
            cfg.merge("not a config")  # type: ignore[arg-type]


class TestOrcapodConfigFromDict:
    def test_empty_dict_returns_default(self):
        from orcapod.config import DEFAULT_CONFIG, OrcapodConfig

        assert OrcapodConfig.from_dict({}) == DEFAULT_CONFIG

    def test_full_sections_round_trip(self):
        from orcapod.config import OrcapodConfig

        data = {
            "hashing": {},
            "display": {"max_rows": 100, "show_source_columns": True},
        }
        cfg = OrcapodConfig.from_dict(data)
        assert cfg.display.max_rows == 100
        assert cfg.display.show_source_columns is True

    def test_unknown_section_warns(self, caplog):
        import logging

        from orcapod.config import OrcapodConfig

        with caplog.at_level(logging.WARNING, logger="orcapod.config"):
            OrcapodConfig.from_dict({"typo_section": {"foo": 1}})
        assert "typo_section" in caplog.text

    def test_unknown_field_within_section_warns(self, caplog):
        import logging

        from orcapod.config import OrcapodConfig

        with caplog.at_level(logging.WARNING, logger="orcapod.config"):
            OrcapodConfig.from_dict({"display": {"max_rwos": 50}})
        assert "max_rwos" in caplog.text

    def test_source_path_appears_in_warning(self, caplog):
        import logging

        from orcapod.config import OrcapodConfig

        with caplog.at_level(logging.WARNING, logger="orcapod.config"):
            OrcapodConfig.from_dict(
                {"bad_section": {}}, source_path=Path("/some/config.toml")
            )
        assert "/some/config.toml" in caplog.text

    def test_removed_datetime_section_warns_and_uses_defaults(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from orcapod.config import DEFAULT_CONFIG, OrcapodConfig

        cfg = OrcapodConfig.from_dict({"datetime": {"timezone_policy": "coerce_utc"}})
        assert cfg == DEFAULT_CONFIG
        assert "Unknown config section 'datetime'" in caplog.text

    def test_non_dict_hashing_section_warns_and_uses_defaults(self, caplog):
        import logging

        from orcapod.config import OrcapodConfig

        with caplog.at_level(logging.WARNING, logger="orcapod.config"):
            cfg = OrcapodConfig.from_dict({"hashing": "not-a-table"})
        assert "hashing" in caplog.text
        assert cfg == OrcapodConfig()

    def test_non_dict_display_section_warns_and_uses_defaults(self, caplog):
        import logging

        from orcapod.config import OrcapodConfig

        with caplog.at_level(logging.WARNING, logger="orcapod.config"):
            cfg = OrcapodConfig.from_dict({"display": 42})
        assert "display" in caplog.text
        assert cfg.display.max_rows is None  # falls back to default


class TestLoadConfig:
    def test_removed_datetime_section_warns_and_uses_defaults(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        from orcapod.config import DEFAULT_CONFIG, load_config

        project_cfg = tmp_path / "orcapod_config.toml"
        _ = project_cfg.write_text('[datetime]\ntimezone_policy = "coerce_utc"\n')
        cfg = load_config(project_cfg, tmp_path / "missing.toml")
        assert cfg == DEFAULT_CONFIG
        assert f"Unknown config section 'datetime' in {project_cfg}" in caplog.text

    def test_no_files_returns_default(self, tmp_path):
        from orcapod.config import DEFAULT_CONFIG, load_config

        result = load_config(
            project_config_path=tmp_path / "nonexistent.toml",
            user_config_path=tmp_path / "nonexistent.toml",
        )
        assert result == DEFAULT_CONFIG

    def test_user_global_config_applied(self, tmp_path):
        from orcapod.config import load_config

        user_cfg = tmp_path / "config.toml"
        user_cfg.write_text("[display]\nmax_rows = 8\n")
        result = load_config(
            user_config_path=user_cfg,
            project_config_path=tmp_path / "nonexistent.toml",
        )
        assert result.display.max_rows == 8

    def test_project_local_config_applied(self, tmp_path):
        from orcapod.config import load_config

        project_cfg = tmp_path / "orcapod_config.toml"
        project_cfg.write_text("[display]\nmax_rows = 50\n")
        result = load_config(
            project_config_path=project_cfg,
            user_config_path=tmp_path / "nonexistent.toml",
        )
        assert result.display.max_rows == 50

    def test_project_local_wins_over_user_global(self, tmp_path):
        from orcapod.config import load_config

        user_cfg = tmp_path / "user.toml"
        user_cfg.write_text("[display]\nmax_rows = 6\n")
        project_cfg = tmp_path / "project.toml"
        project_cfg.write_text("[display]\nmax_rows = 10\n")
        result = load_config(user_config_path=user_cfg, project_config_path=project_cfg)
        assert result.display.max_rows == 10

    def test_malformed_toml_raises_value_error(self, tmp_path):
        import pytest

        from orcapod.config import load_config

        bad_cfg = tmp_path / "bad.toml"
        bad_cfg.write_text("this is not valid toml ][[[")
        with pytest.raises(ValueError, match=str(bad_cfg)):
            load_config(
                project_config_path=bad_cfg,
                user_config_path=tmp_path / "nonexistent.toml",
            )

    def test_explicit_paths_used(self, tmp_path):
        from orcapod.config import load_config

        cfg_file = tmp_path / "custom.toml"
        cfg_file.write_text("[display]\nshow_source_columns = true\n")
        result = load_config(
            project_config_path=cfg_file,
            user_config_path=tmp_path / "nonexistent.toml",
        )
        assert result.display.show_source_columns is True


class TestOrcapodConfigTopLevelExport:
    def test_can_import_orcapod_config(self):
        from orcapod import OrcapodConfig  # noqa: F401

    def test_can_import_hashing_config(self):
        from orcapod import HashingConfig  # noqa: F401

    def test_can_import_display_config(self):
        from orcapod import DisplayConfig  # noqa: F401

    def test_can_import_load_config(self):
        from orcapod import load_config  # noqa: F401

    def test_orcapod_config_in_all(self):
        import orcapod

        assert "OrcapodConfig" in orcapod.__all__

    def test_hashing_config_in_all(self):
        import orcapod

        assert "HashingConfig" in orcapod.__all__

    def test_display_config_in_all(self):
        import orcapod

        assert "DisplayConfig" in orcapod.__all__

    def test_load_config_in_all(self):
        import orcapod

        assert "load_config" in orcapod.__all__

    def test_default_config_in_all(self):
        import orcapod

        assert "DEFAULT_CONFIG" in orcapod.__all__
