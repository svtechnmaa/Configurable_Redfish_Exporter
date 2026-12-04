"""T022: config/schema/debug containment and canonical-IP tests (SC-010)."""

from __future__ import annotations

from pathlib import Path

import pytest

from redfish_collector.core.security.containment import (
    ContainmentError,
    canonicalize_address,
    debug_artifact_dirname,
    resolve_config_path,
    resolve_debug_artifact_path,
    resolve_schema_path,
    validate_config_stem,
    validate_schema_filename,
)


class TestCanonicalIP:
    def test_accepts_ipv4(self) -> None:
        assert canonicalize_address("192.0.2.10") == "192.0.2.10"

    def test_accepts_ipv6(self) -> None:
        assert canonicalize_address("2001:db8::1") == "2001:db8::1"

    def test_equivalent_ipv6_spellings_normalize_the_same(self) -> None:
        assert canonicalize_address("2001:0db8:0000:0000:0000:0000:0000:0001") == canonicalize_address("2001:db8::1")

    def test_rejects_non_ip(self) -> None:
        with pytest.raises(ContainmentError):
            canonicalize_address("not-an-ip")

    def test_rejects_hostname(self) -> None:
        with pytest.raises(ContainmentError):
            canonicalize_address("example.com")


class TestConfigStem:
    @pytest.mark.parametrize("value", ["sample", "a", "A1_-", "x" * 64])
    def test_valid_stems_accepted(self, value: str) -> None:
        assert validate_config_stem(value) == value

    @pytest.mark.parametrize(
        "value",
        [
            "../etc/passwd",
            "/etc/passwd",
            "sample.yml",  # extension must not be included in the stem
            "sample/../../etc",
            "",
            ".hidden",
            "-leading-dash",
            "x" * 65,
            "sample;rm -rf",
        ],
    )
    def test_invalid_stems_rejected(self, value: str) -> None:
        with pytest.raises(ContainmentError):
            validate_config_stem(value)


class TestSchemaFilename:
    @pytest.mark.parametrize("value", ["Common.yml", "HPEProLiantGen11.yml", "a.yml"])
    def test_valid_filenames_accepted(self, value: str) -> None:
        assert validate_schema_filename(value) == value

    @pytest.mark.parametrize(
        "value",
        [
            "Common.yaml",
            "Common.yml.bak",
            "../Common.yml",
            "/etc/Common.yml",
            "Common",
            ".yml",
            "Common.YML",
            "Common.yml/../../etc",
        ],
    )
    def test_invalid_filenames_rejected(self, value: str) -> None:
        with pytest.raises(ContainmentError):
            validate_schema_filename(value)


class TestPathTraversalRejectedBeforeFilesystem:
    def test_config_traversal_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ContainmentError):
            resolve_config_path(tmp_path, "../../../etc/passwd")

    def test_schema_traversal_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ContainmentError):
            resolve_schema_path(tmp_path, "../../../etc/passwd.yml")

    def test_symlink_escape_rejected(self, tmp_path: Path) -> None:
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "secret.yml").write_text("x", encoding="utf-8")
        configs_dir = tmp_path / "configs"
        configs_dir.mkdir()
        # Basename pattern passes ("escape" is valid), so this exercises the
        # realpath-containment layer specifically: a symlink whose target
        # resolves outside the containment root must still be rejected.
        (configs_dir / "escape.yml").symlink_to(outside / "secret.yml")
        with pytest.raises(ContainmentError):
            resolve_schema_path(configs_dir, "escape.yml")

    def test_valid_config_resolves_under_root(self, tmp_path: Path) -> None:
        (tmp_path / "sample.yml").write_text("x", encoding="utf-8")
        resolved = resolve_config_path(tmp_path, "sample")
        assert resolved == (tmp_path / "sample.yml").resolve()

    def test_double_suffix_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ContainmentError):
            resolve_schema_path(tmp_path, "Common.yml.yml")


class TestDebugArtifactPath:
    def test_dirname_is_a_hash_not_raw_input(self) -> None:
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        assert dirname != "192.0.2.10"
        assert "sample" not in dirname
        assert len(dirname) == 64  # sha256 hex digest

    def test_dirname_deterministic(self) -> None:
        assert debug_artifact_dirname("192.0.2.10", "sample") == debug_artifact_dirname("192.0.2.10", "sample")

    def test_different_config_different_dirname(self) -> None:
        assert debug_artifact_dirname("192.0.2.10", "sample") != debug_artifact_dirname("192.0.2.10", "other")

    def test_relative_root_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ContainmentError):
            resolve_debug_artifact_path("relative/root", "192.0.2.10", "sample", "RawFastData.json")

    def test_valid_artifact_path_resolves_under_root(self, tmp_path: Path) -> None:
        resolved = resolve_debug_artifact_path(tmp_path, "192.0.2.10", "sample", "RawFastData.json")
        assert tmp_path.resolve() in resolved.parents

    def test_traversal_in_filename_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ContainmentError):
            resolve_debug_artifact_path(tmp_path, "192.0.2.10", "sample", "../../../etc/passwd")
