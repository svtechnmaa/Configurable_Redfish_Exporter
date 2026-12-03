"""T017: v1 compatibility tests for the legacy adapter (schema/legacy.py)."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
import yaml

from redfish_collector.core import rawCollector
from redfish_collector.core.schema.legacy import (
    LEGACY_FAST_COMPONENTS,
    collect_legacy_lane,
    derive_serverid_from_system_uri,
    select_legacy_vendor_schema,
)
from fixture_transport import install_fixture_transport

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates"
# T017 exercises the PERMANENT v1 bridge itself, which needs genuine v1-shape
# schema files. Production templates/schemas/Common.yml is now v2 (T021/T046
# migrated it); this frozen reference directory (git-show-extracted from the
# baseline commit, see tests/fixtures/legacy_source_manifest.json) keeps these
# tests exercising the real, unmodified v1 shape.
LEGACY_REFERENCE_DIR = REPO_ROOT / "tests" / "fixtures" / "legacy_reference_schemas"
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"


class TestServerIdDerivation:
    def test_derives_from_uri_leaf_not_response_id(self) -> None:
        # The whole point: this function takes only a URI string, so it is
        # structurally incapable of reading a response body's `Id` — this
        # test documents that guarantee explicitly.
        assert derive_serverid_from_system_uri("/redfish/v1/Systems/1") == "1"
        assert derive_serverid_from_system_uri("https://host/redfish/v1/Systems/System.Embedded.1") == "System.Embedded.1"

    def test_raises_on_malformed_uri(self) -> None:
        with pytest.raises(ValueError):
            derive_serverid_from_system_uri("")


class TestLegacyVendorSelectionAgainstShippedCommonYml:
    @pytest.fixture
    def model_schema(self) -> dict:
        common = yaml.safe_load((LEGACY_REFERENCE_DIR / "schemas" / "Common.yml").read_text(encoding="utf-8"))
        return common["ModelSchema"]

    @pytest.mark.parametrize(
        "manufacturer,model,expected",
        [
            ("HPE", "ProLiant DL380 Gen9", "HPEProLiantGen9.yml"),
            ("HPE", "ProLiant DL380 Gen10", "HPEProLiantGen10.yml"),
            ("HPE", "ProLiant DL380 Gen11", "HPEProLiantGen11.yml"),
            ("Dell Inc.", "PowerEdge R750", "DellPowerEdgeR750.yml"),
            ("Dell Inc.", "PowerEdge R650", "DellPowerEdgeR650.yml"),
            ("Dell Inc.", "PowerEdge R630", "DellPowerEdgeR630.yml"),
            ("Dell Inc.", "PowerEdge R6515", "DellPowerEdgeR6515.yml"),
        ],
    )
    def test_selects_every_shipped_model(self, model_schema: dict, manufacturer: str, model: str, expected: str) -> None:
        assert select_legacy_vendor_schema(model_schema, manufacturer=manufacturer, model=model) == expected


class TestLegacyLanePlacement:
    """`research.md` Group 3 (item 4): Fast is `Common` ONLY for every
    external v1 schema; every other component actually present is Slow —
    proven dynamically from the real shipped Gen11 legacy reference
    schema's own component set, not a fixed enumeration (a fixed Slow
    allow-list would silently drop any component name outside it from
    both lanes)."""

    def test_fast_is_common_only(self) -> None:
        assert LEGACY_FAST_COMPONENTS == {"Common"}

    @pytest.mark.anyio
    async def test_fast_lane_only_touches_common(self, monkeypatch: pytest.MonkeyPatch) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.60"
        )
        schema = yaml.safe_load((LEGACY_REFERENCE_DIR / "schemas" / "HPEProLiantGen11.yml").read_text(encoding="utf-8"))
        session = rawCollector.ClientSession()
        semaphore = asyncio.Semaphore(8)
        async with session:
            result = await collect_legacy_lane(
                schema["Metadata"], {"serverid": "1"}, "tok", "info", session, semaphore, "192.0.2.60", lane="fast"
            )
        assert set(result) == {"Common"}
        touched_paths = {c["path"] for c in installed.call_log.calls}
        assert "/redfish/v1/Systems/1/Storage" not in touched_paths
        assert "/redfish/v1/Systems/1/Memory" not in touched_paths
        # Thermal/Power previously (incorrectly) ran under Fast — they must
        # not be touched by the Fast lane any longer.
        assert "/redfish/v1/Chassis/1/Thermal" not in touched_paths
        assert "/redfish/v1/Chassis/1/Power" not in touched_paths

    @pytest.mark.anyio
    async def test_slow_lane_touches_every_component_present_except_common(self, monkeypatch: pytest.MonkeyPatch) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.61"
        )
        schema = yaml.safe_load((LEGACY_REFERENCE_DIR / "schemas" / "HPEProLiantGen11.yml").read_text(encoding="utf-8"))
        session = rawCollector.ClientSession()
        semaphore = asyncio.Semaphore(8)
        async with session:
            result = await collect_legacy_lane(
                schema["Metadata"], {"serverid": "1"}, "tok", "info", session, semaphore, "192.0.2.61", lane="slow"
            )
        expected_slow = set(schema["Metadata"]) - {"Common"}
        assert expected_slow == {"ArrayController", "MemoryDIMM", "EthernetInterface", "Processor", "Thermal", "Power"}
        assert set(result) == expected_slow
        touched_paths = {c["path"] for c in installed.call_log.calls}
        # Thermal/Power now correctly run under Slow, alongside every other
        # non-Common component this schema declares.
        assert "/redfish/v1/Chassis/1/Thermal" in touched_paths
        assert "/redfish/v1/Chassis/1/Power" in touched_paths
        assert "/redfish/v1/Systems/1/Storage" in touched_paths

    @pytest.mark.anyio
    async def test_slow_lane_includes_an_unrecognized_component_name_not_dropped(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The prior fixed `LEGACY_SLOW_COMPONENTS` allow-list would have
        silently dropped a component name it didn't enumerate — this
        proves an externally-supplied v1 schema with a genuinely novel
        component name is still collected under Slow (everything except
        Common), never dropped from both lanes."""
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.63"
        )
        schema = yaml.safe_load((LEGACY_REFERENCE_DIR / "schemas" / "HPEProLiantGen11.yml").read_text(encoding="utf-8"))
        metadata = dict(schema["Metadata"])
        metadata["SomeFutureComponent"] = metadata["Processor"]  # reuse a real, fetchable node shape
        session = rawCollector.ClientSession()
        semaphore = asyncio.Semaphore(8)
        async with session:
            result = await collect_legacy_lane(
                metadata, {"serverid": "1"}, "tok", "info", session, semaphore, "192.0.2.63", lane="slow"
            )
        assert "SomeFutureComponent" in result


class TestFastPlusSlowEquivalentToMonolithicCollection:
    @pytest.mark.anyio
    async def test_merged_lanes_equal_monolithic_datacollector_output(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Proves the lane-split adapter is a pure partition of today's
        single `dataCollector` gather — merging both lanes' results must
        equal the monolithic call's `dataRaw`, component-for-component."""
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.62"
        )
        schema = yaml.safe_load((LEGACY_REFERENCE_DIR / "schemas" / "HPEProLiantGen11.yml").read_text(encoding="utf-8"))

        # Monolithic path: today's unmodified dataCollector.
        monolithic_raw, _, _ = await rawCollector.dataCollector(
            "192.0.2.62", "readonly", "fixture-not-a-real-secret", str(LEGACY_REFERENCE_DIR) + "/", "info"
        )

        # Lane-split path.
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.62"
        )
        session = rawCollector.ClientSession()
        semaphore = asyncio.Semaphore(8)
        async with session:
            fast = await collect_legacy_lane(
                schema["Metadata"], {"serverid": "1"}, "tok", "info", session, semaphore, "192.0.2.62", lane="fast"
            )
            slow = await collect_legacy_lane(
                schema["Metadata"], {"serverid": "1"}, "tok", "info", session, semaphore, "192.0.2.62", lane="slow"
            )
        merged = {**fast, **slow}
        assert set(merged) == set(monolithic_raw)
        for component in monolithic_raw:
            assert merged[component] == monolithic_raw[component], f"component {component!r} diverged"
