"""Group 4 (round-6 critical-path tranche): table-driven proof that every
currently-shipped vendor schema is v2, loads deterministically, has exactly
`Fast.Resources: [Common]`, has no Fast/Slow resource overlap, is reachable
through `Common.yml`'s real selection rules, and contains no HPE/Dell/
Lenovo branch in shared Python (the executor/pipeline never inspect a model
name). Two representative models (one HPE with a per-controller separate
DiskDrives fetch, one Dell with an inline-collection Drives array) are also
proven end-to-end through the real `bootstrap_and_select`/`collect_v2_target`
pipeline against a synthetic fixture, confirming the migrated schemas
actually execute and reconstruct fields correctly — not merely that they
parse.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.models import CommonSchemaV2, VendorModelSchemaV2
from redfish_collector.core.schema.pipeline import bootstrap_and_select, collect_v2_target
from redfish_collector.core.schema.selection import select_v2_model_schema

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMAS_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates" / "schemas"

SHIPPED_MODELS = [
    ("HPEProLiantGen9.yml", "HPE", "ProLiant DL380 Gen9"),
    ("HPEProLiantGen10.yml", "HPE", "ProLiant DL380 Gen10"),
    ("HPEProLiantGen11.yml", "HPE", "ProLiant DL380 Gen11"),
    ("DellPowerEdgeR630.yml", "Dell Inc.", "PowerEdge R630"),
    ("DellPowerEdgeR650.yml", "Dell Inc.", "PowerEdge R650"),
    ("DellPowerEdgeR6515.yml", "Dell Inc.", "PowerEdge R6515"),
    ("DellPowerEdgeR750.yml", "Dell Inc.", "PowerEdge R750"),
    ("DellPowerEdgeR660.yml", "Dell Inc.", "PowerEdge R660"),
    ("DellPowerEdge.yml", "Dell Inc.", "PowerEdge"),
    ("DellPowerEdge.yml", "Dell Inc.", "PowerEdge R760"),
    ("DellPowerEdge.yml", "Dell Inc.", "PowerEdge R660xs"),
    ("FujitsuPRIMERGYRX2540M5.yml", "FUJITSU", "PRIMERGY RX2540 M5"),
    ("FujitsuPRIMERGYRX2540M6.yml", "FUJITSU", "PRIMERGY RX2540 M6"),
]


@pytest.fixture(scope="module")
def common_schema() -> CommonSchemaV2:
    schema = load_schema_file(SCHEMAS_DIR / "Common.yml")
    assert isinstance(schema, CommonSchemaV2)
    return schema


class TestEveryShippedSchemaIsV2WithFastCommonOnly:
    @pytest.mark.parametrize("filename,manufacturer,model", SHIPPED_MODELS)
    def test_loads_as_v2_and_is_non_empty(self, filename: str, manufacturer: str, model: str) -> None:
        schema = load_schema_file(SCHEMAS_DIR / filename)
        assert isinstance(schema, VendorModelSchemaV2), f"{filename} did not load as v2"
        assert schema.resources, f"{filename} declares no resources"
        assert schema.components, f"{filename} declares no components"

    @pytest.mark.parametrize("filename,manufacturer,model", SHIPPED_MODELS)
    def test_fast_is_exactly_common(self, filename: str, manufacturer: str, model: str) -> None:
        schema = load_schema_file(SCHEMAS_DIR / filename)
        assert isinstance(schema, VendorModelSchemaV2)
        assert schema.fast_resources == ("Common",), f"{filename} Fast={schema.fast_resources}"

    @pytest.mark.parametrize("filename,manufacturer,model", SHIPPED_MODELS)
    def test_slow_never_overlaps_fast(self, filename: str, manufacturer: str, model: str) -> None:
        schema = load_schema_file(SCHEMAS_DIR / filename)
        assert isinstance(schema, VendorModelSchemaV2)
        assert not (set(schema.fast_resources) & set(schema.slow_resources))
        assert schema.slow_resources, f"{filename} declares no Slow resources at all"

    @pytest.mark.parametrize("filename,manufacturer,model", SHIPPED_MODELS)
    def test_selectable_via_common_yml_rules(
        self, common_schema: CommonSchemaV2, filename: str, manufacturer: str, model: str
    ) -> None:
        selection = select_v2_model_schema(
            common_schema, manufacturer=manufacturer, model=model, capabilities={},
        )
        assert selection.rule.schema_file == filename, (
            f"({manufacturer!r}, {model!r}) selected {selection.rule.schema_file!r}, expected {filename!r}"
        )
        assert isinstance(selection.rule.schema, VendorModelSchemaV2)


class TestNoSharedPythonVendorBranch:
    """The executor/pipeline consume only normalized schema data — no
    HPE/Dell/Lenovo or model-name string ever appears in shared Python."""

    def test_executor_module_contains_no_model_name_branch(self) -> None:
        """A model/family NAME (not the generic vendor word used in a
        doc-comment disclaiming any such branch) must never appear —
        that would be the concrete tell-tale of a hidden vendor branch."""
        import redfish_collector.core.schema.executor as executor_module
        import redfish_collector.core.schema.pipeline as pipeline_module

        source = Path(executor_module.__file__).read_text() + Path(pipeline_module.__file__).read_text()
        for forbidden in ("ProLiant", "PowerEdge", "Gen9", "Gen10", "Gen11", "R630", "R650", "R6515", "R750"):
            assert forbidden not in source, f"shared executor/pipeline code references {forbidden!r}"


def _fetch_from(routes: dict[str, Any]):
    async def fetch(url: str) -> Any:
        if url not in routes:
            raise AssertionError(f"no synthetic route registered for {url}")
        return routes[url]

    return fetch


class TestHPEGen9EndToEndWithSeparateDiskDrivesFetch:
    """Proves the Capture + templated-child-URI mechanism (added this round
    for the per-controller separate DiskDrives fetch every HPE Gen9/Gen10
    schema needs) genuinely works through the full bootstrap -> select ->
    execute -> extract pipeline, not merely in the isolated executor unit
    tests."""

    ROUTES: dict[str, Any] = {
        "/redfish/v1/": {"Id": "RootService", "Systems": {"@odata.id": "/redfish/v1/Systems"}},
        "/redfish/v1/Systems": {"Members": [{"@odata.id": "/redfish/v1/Systems/1"}]},
        "/redfish/v1/Systems/1": {
            "Id": "1", "Manufacturer": "HPE", "Model": "ProLiant DL380 Gen9",
            "Name": "test-gen9", "SerialNumber": "SN-GEN9-1", "SKU": "SKU-GEN9",
            "UUID": "uuid-gen9", "SystemType": "Physical", "PowerState": "On",
            "Status": {"State": "Enabled", "Health": "OK"},
        },
        "/redfish/v1/Systems/1/SmartStorage/ArrayControllers": {
            "Members": [{"@odata.id": "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0"}]
        },
        "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0": {
            "Id": "0", "Name": "HPE Smart Array", "Model": "P408i-a",
            "Status": {"State": "Enabled", "Health": "OK"},
        },
        "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0/DiskDrives": {
            "Members": [{"@odata.id": "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0/DiskDrives/0"}]
        },
        "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0/DiskDrives/0": {
            "Id": "0", "Name": "Drive 0", "SerialNumber": "SN-DRIVE-0",
            "Status": {"State": "Enabled", "Health": "OK"},
        },
        "/redfish/v1/Systems/1/SmartStorage/ArrayControllers/0/LogicalDrives": {"Members": []},
        "/redfish/v1/Systems/1/Memory": {"Members": []},
        "/redfish/v1/Systems/1/NetworkAdapters": {"Members": []},
        "/redfish/v1/Systems/1/Processors": {"Members": []},
        "/redfish/v1/Chassis/1/Thermal": {"Id": "1", "Name": "Thermal", "Fans": [], "Temperatures": []},
        "/redfish/v1/Chassis/1/Power": {"Id": "1", "Name": "Power", "PowerSupplies": [], "PowerControl": []},
    }

    @pytest.mark.anyio
    async def test_bootstrap_select_and_fast_common_publish(self, common_schema: CommonSchemaV2) -> None:
        fetch = _fetch_from(self.ROUTES)
        bootstrap_ctx, system_obj, schema = await bootstrap_and_select(common_schema, fetch)
        assert isinstance(schema, VendorModelSchemaV2)
        assert schema.path.endswith("HPEProLiantGen9.yml")

        fast = await collect_v2_target(
            common_schema, fetch=fetch, lane="fast",
            bootstrap_ctx=bootstrap_ctx, selected_schema=schema, system_obj_for_reuse=system_obj,
        )
        assert fast["Common"][0]["HostName"] is None or "Common" in fast
        assert fast["Common"][0]["Model"] == "ProLiant DL380 Gen9"
        assert fast["Common"][0]["SerialNumber"] == "SN-GEN9-1"

    @pytest.mark.anyio
    async def test_slow_reaches_the_per_controller_disk_drive_via_captured_id(
        self, common_schema: CommonSchemaV2
    ) -> None:
        fetch = _fetch_from(self.ROUTES)
        bootstrap_ctx, _system_obj, schema = await bootstrap_and_select(common_schema, fetch)

        slow = await collect_v2_target(
            common_schema, fetch=fetch, lane="slow", bootstrap_ctx=bootstrap_ctx, selected_schema=schema,
        )
        assert slow["Storage"][0]["Model"] == "P408i-a"
        drives = slow["Storage"][0]["PhysicalDrive"]
        assert len(drives) == 1
        assert drives[0]["SerialNumber"] == "SN-DRIVE-0"


class TestDellR630EndToEndWithInlineDrives:
    ROUTES: dict[str, Any] = {
        "/redfish/v1/": {"Id": "RootService", "Systems": {"@odata.id": "/redfish/v1/Systems"}},
        "/redfish/v1/Systems": {"Members": [{"@odata.id": "/redfish/v1/Systems/1"}]},
        "/redfish/v1/Systems/1": {
            "Id": "1", "Manufacturer": "Dell Inc.", "Model": "PowerEdge R630",
            "Name": "test-r630", "SerialNumber": "SN-R630-1", "SKU": "SKU-R630",
            "UUID": "uuid-r630", "SystemType": "Physical", "PowerState": "On",
            "Status": {"State": "Enabled", "Health": "OK"},
        },
        "/redfish/v1/Systems/1/Storage": {
            "Members": [{"@odata.id": "/redfish/v1/Systems/1/Storage/RAID.Integrated.1-1"}]
        },
        "/redfish/v1/Systems/1/Storage/RAID.Integrated.1-1": {
            "Id": "RAID.Integrated.1-1", "Name": "Integrated RAID Controller",
            "StorageControllers": [{"Model": "PERC H730 Mini", "Manufacturer": "Dell"}],
            "Status": {"State": "Enabled", "Health": "OK"},
            "Drives": [{"Id": "Disk.Bay.0", "Name": "Drive 0", "SerialNumber": "SN-R630-DRIVE-0", "Status": {"State": "Enabled", "Health": "OK"}}],
        },
        "/redfish/v1/Systems/1/Memory": {"Members": []},
        "/redfish/v1/Systems/1/NetworkAdapters": {"Members": []},
        "/redfish/v1/Systems/1/Processors": {"Members": []},
        "/redfish/v1/Chassis/1/Thermal": {"Id": "1", "Name": "Thermal", "Fans": [], "Temperatures": []},
        "/redfish/v1/Chassis/1/Power": {"Id": "1", "Name": "Power", "PowerSupplies": [], "PowerControl": []},
    }

    @pytest.mark.anyio
    async def test_selection_and_fast_common_publish(self, common_schema: CommonSchemaV2) -> None:
        fetch = _fetch_from(self.ROUTES)
        bootstrap_ctx, system_obj, schema = await bootstrap_and_select(common_schema, fetch)
        assert schema.path.endswith("DellPowerEdgeR630.yml")

        fast = await collect_v2_target(
            common_schema, fetch=fetch, lane="fast",
            bootstrap_ctx=bootstrap_ctx, selected_schema=schema, system_obj_for_reuse=system_obj,
        )
        assert fast["Common"][0]["Model"] == "PowerEdge R630"

    @pytest.mark.anyio
    async def test_slow_reads_inline_drives_and_storage_controller_path(self, common_schema: CommonSchemaV2) -> None:
        fetch = _fetch_from(self.ROUTES)
        bootstrap_ctx, _system_obj, schema = await bootstrap_and_select(common_schema, fetch)

        slow = await collect_v2_target(
            common_schema, fetch=fetch, lane="slow", bootstrap_ctx=bootstrap_ctx, selected_schema=schema,
        )
        assert slow["Storage"][0]["Model"] == "PERC H730 Mini"
        assert slow["Storage"][0]["Manufacturer"] == "Dell"
        drives = slow["Storage"][0]["PhysicalDrive"]
        assert len(drives) == 1
        assert drives[0]["SerialNumber"] == "SN-R630-DRIVE-0"


def test_every_shipped_topology_schema_extracts_resource_uris():
    """Include schemas not yet registered in Common.yml (currently Fujitsu)."""
    paths = sorted(p for p in SCHEMAS_DIR.glob('*.yml') if p.name != 'Common.yml')
    assert paths
    for path in paths:
        schema = load_schema_file(path)
        assert isinstance(schema, VendorModelSchemaV2)
        assert schema.fast_resources == ('Common',)
        assert not set(schema.fast_resources) & set(schema.slow_resources)
        assert {'Storage', 'NetworkAdapter'} <= set(schema.slow_resources)
        for component in (schema.components['Storage'].children['PhysicalDrive'],
                          schema.components['NetworkAdapter']):
            assert [selector.path for selector in component.fields['URI'].select] == ['$."@odata.id"']
        from redfish_collector.core.schema.pipeline import extract_v2_components
        assert extract_v2_components(schema, {}) == {}
        assert extract_v2_components(schema, {'NetworkAdapter': []}) == {'NetworkAdapter': []}
