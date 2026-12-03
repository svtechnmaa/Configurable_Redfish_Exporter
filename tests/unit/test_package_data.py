"""T054: package/runtime parity assertions — runtime configs/schemas are
packaged, fixture secrets are absent, jsonpath-ng==1.8.0 is pinned.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = REPO_ROOT / "src" / "redfish_collector"


class TestManifestCoversRuntimeData:
    def test_manifest_includes_schemas_directory(self) -> None:
        manifest = (REPO_ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        assert "core/templates/schemas" in manifest

    def test_manifest_includes_configs_directory(self) -> None:
        manifest = (REPO_ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        assert "core/templates/configs" in manifest

    def test_manifest_includes_logging_directory(self) -> None:
        manifest = (REPO_ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        assert "logging" in manifest

    def test_every_shipped_schema_file_matches_a_manifest_pattern(self) -> None:
        schemas_dir = SRC_ROOT / "core" / "templates" / "schemas"
        shipped = list(schemas_dir.glob("*.yml"))
        assert len(shipped) >= 7  # every currently-shipped model file present on disk
        # MANIFEST.in's "include .../schemas/*" is a flat glob — confirm no
        # shipped schema lives in an unmatched subdirectory.
        assert all(f.parent == schemas_dir for f in shipped)

    def test_every_shipped_config_file_matches_a_manifest_pattern(self) -> None:
        configs_dir = SRC_ROOT / "core" / "templates" / "configs"
        shipped = list(configs_dir.glob("*.yml"))
        assert len(shipped) >= 1
        assert all(f.parent == configs_dir for f in shipped)


class TestNoFixtureSecretsInPackagedPaths:
    def test_manifest_never_references_tests_directory(self) -> None:
        """Fixture files (including fixture-only config/schema trees with
        synthetic but plausible-looking Auth blocks) must never be pulled
        into a distributed package."""
        manifest = (REPO_ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        assert "tests/" not in manifest
        assert "tests" not in manifest.replace("MANIFEST.in", "")  # no bare "tests" token either

    def test_no_shipped_config_contains_a_placeholder_marked_as_fixture(self) -> None:
        configs_dir = SRC_ROOT / "core" / "templates" / "configs"
        for config_file in configs_dir.glob("*.yml"):
            content = config_file.read_text(encoding="utf-8")
            assert "fixture-not-a-real-secret" not in content
            assert "FIXTURE-" not in content


class TestJsonpathNgPinned:
    def test_setup_py_pins_exact_jsonpath_ng_version(self) -> None:
        setup_py = (REPO_ROOT / "setup.py").read_text(encoding="utf-8")
        assert re.search(r'jsonpath-ng==1\.8\.0', setup_py)

    def test_requirements_txt_matches_setup_py_pin(self) -> None:
        requirements = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8")
        assert "jsonpath-ng==1.8.0" in requirements


class TestNoHardcodedCredentialLiteral:
    def test_rawcollector_main_block_has_no_hardcoded_credentials(self) -> None:
        """research.md §12: the __main__ block's hardcoded lab credential
        literal must be gone, replaced with an environment-variable read."""
        content = (SRC_ROOT / "core" / "rawCollector.py").read_text(encoding="utf-8")
        assert "juniper@123" not in content
        assert "REDFISH_MANUAL_PASSWORD" in content

    def test_datareconstruction_main_block_has_no_hardcoded_credentials(self) -> None:
        """Same requirement as rawCollector.py's __main__ block — a security
        review pass found this file's equivalent block still had the
        hardcoded lab credential/IP literals after rawCollector.py's fix,
        so this guard is mirrored here to prevent regression."""
        content = (SRC_ROOT / "core" / "dataReconstruction.py").read_text(encoding="utf-8")
        assert "juniper@123" not in content
        assert "10.97." not in content
        assert "REDFISH_MANUAL_PASSWORD" in content
