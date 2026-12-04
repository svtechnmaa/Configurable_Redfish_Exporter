"""T020: migrated-schema equivalence + YAML-only extensibility tests (SC-007/SC-008).

`templates/schemas/Common.yml`/`HPEProLiantGen11.yml`/`DellPowerEdgeR650.yml`
are now the real, migrated v2 production files (cut over atomically with
T046, the router rewire — see `tests/fixtures/schemas_migrated/` for the
staging history). This test proves the v2 pipeline's collected-data
structure (not just the final Prometheus text `test_legacy_baseline.py`'s
router-level golden tests already cover) is equivalent field-for-field to
the ORIGINAL v1 behavior, using `tests/fixtures/legacy_reference_schemas/`
(git-show-extracted from the frozen baseline commit) as the "legacy" side
of the comparison, since the production files are no longer v1 shape.
"""

from __future__ import annotations

import copy
from pathlib import Path

import pytest
import yaml

from redfish_collector.core import rawCollector
from redfish_collector.core.dataReconstruction import dataReconstructor
from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.models import CommonSchemaV2, VendorModelSchemaV2
from redfish_collector.core.schema.pipeline import bootstrap_and_select, collect_v2_target
from fixture_transport import install_fixture_transport

# `Power` is legacy's one structural exception: v1's Data.Power has no Id/Name
# mapping of its own (only its nested PowerSupplies/PowerControl do), so
# `dataReconstructor` never adds Id/Name keys to that wrapper. The v2 contract
# REQUIRES Identity.Select + at least one Fields entry on every component
# (contracts/schema-format-contract.md §5), so the migrated Power component
# necessarily carries an extra (unused) Id="Unknown"/Name="Unknown" pair.
# No metric in sample.yml has Datapoint="Power" (only "Power.PowerSupplies"/
# "Power.PowerControl"), so these two extra keys never reach Prometheus
# output — they are compared separately below, not via strict equality.
_INERT_EXTRA_KEYS = {"Power": {"Id", "Name"}}


# PR #44 (issue #43) intentionally renamed/reshaped two components in every
# shipped vendor schema: legacy `ArrayController` -> canonical `Storage`
# (gaining URI/FirmwareVersion/CapacityBytes fields and a `LogicalVolume`
# child), and legacy `EthernetInterface` -> canonical `NetworkAdapter` with
# a `PhysicalPort` child (a different Redfish resource, so no field-level
# mapping exists). Those two are therefore checked by
# `_assert_canonical_storage_network` below instead of strict equality:
# every legacy ArrayController / PhysicalDrive field must survive unchanged
# in Storage (additions allowed), and NetworkAdapter must carry ports.
_RENAMED_LEGACY_COMPONENTS = {"ArrayController", "EthernetInterface"}
_CANONICAL_V2_COMPONENTS = {"Storage", "NetworkAdapter"}


def _assert_record_preserves(v2_record: dict, legacy_record: dict, label: str) -> None:
    for key, value in legacy_record.items():
        assert key in v2_record, f"{label}: legacy field {key!r} missing from canonical record"
        if key == "PhysicalDrive":
            assert len(v2_record[key]) == len(value), f"{label}.PhysicalDrive count diverged"
            for v2_drive, legacy_drive in zip(v2_record[key], value):
                _assert_record_preserves(v2_drive, legacy_drive, f"{label}.PhysicalDrive")
        else:
            assert v2_record[key] == value, f"{label}: field {key!r} diverged"


def _assert_canonical_storage_network(v2_collected: dict, legacy_collected: dict) -> None:
    legacy_controllers = legacy_collected["ArrayController"]
    v2_storage = v2_collected["Storage"]
    assert len(v2_storage) == len(legacy_controllers)
    for v2_record, legacy_record in zip(v2_storage, legacy_controllers):
        _assert_record_preserves(v2_record, legacy_record, "Storage")
    assert "ArrayController" not in v2_collected and "EthernetInterface" not in v2_collected
    adapters = v2_collected["NetworkAdapter"]
    assert adapters, "canonical NetworkAdapter expected non-empty"
    assert all(adapter["PhysicalPort"] for adapter in adapters), "every NetworkAdapter expected to carry ports"
    for port in (p for adapter in adapters for p in adapter["PhysicalPort"]):
        assert port["MACAddress"], "PhysicalPort.MACAddress expected populated"


def _assert_collected_data_equivalent(v2_collected: dict, legacy_collected: dict) -> None:
    assert set(v2_collected) - _CANONICAL_V2_COMPONENTS == set(legacy_collected) - _RENAMED_LEGACY_COMPONENTS
    _assert_canonical_storage_network(v2_collected, legacy_collected)
    for component, legacy_records in legacy_collected.items():
        if component in _RENAMED_LEGACY_COMPONENTS:
            continue
        v2_records = v2_collected[component]
        ignored = _INERT_EXTRA_KEYS.get(component, set())
        if not ignored:
            assert v2_records == legacy_records, f"component {component!r} diverged"
            continue
        assert len(v2_records) == len(legacy_records)
        for v2_record, legacy_record in zip(v2_records, legacy_records):
            trimmed = {k: v for k, v in v2_record.items() if k not in ignored}
            assert trimmed == legacy_record, f"component {component!r} diverged beyond the documented inert keys"

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates"
LEGACY_REFERENCE_DIR = REPO_ROOT / "tests" / "fixtures" / "legacy_reference_schemas"
MIGRATED_DIR = TEMPLATES_DIR / "schemas"  # now the real production location
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"
EXTENSIBILITY_SCHEMAS_DIR = REPO_ROOT / "tests" / "fixtures" / "schemas"


def _make_fetch(installed):
    async def fetch(url: str):
        session = installed.session_factory()
        async with session.get(url) as resp:
            resp.raise_for_status()
            return await resp.json()

    return fetch


class TestMigratedSchemasMatchGolden:
    @pytest.mark.anyio
    async def test_hpe_gen11_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Legacy (today's shipped) path: full monolithic collect + reconstruct.
        installed_legacy = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.70"
        )
        data_raw, data_new_schema, model_schema_dir = await rawCollector.dataCollector(
            "192.0.2.70", "readonly", "fixture-not-a-real-secret", str(LEGACY_REFERENCE_DIR) + "/", "info"
        )
        legacy_collected = dataReconstructor(data_raw, data_new_schema, model_schema_dir, "192.0.2.70", "info")

        # New v2 path: bootstrap + select + execute + extract, both lanes merged.
        installed_v2 = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.70"
        )
        common = load_schema_file(MIGRATED_DIR / "Common.yml")
        assert isinstance(common, CommonSchemaV2)
        fetch = _make_fetch(installed_v2)
        fast = await collect_v2_target(common, fetch=fetch, lane="fast")
        slow = await collect_v2_target(common, fetch=fetch, lane="slow")
        v2_collected = {**fast, **slow}

        _assert_collected_data_equivalent(v2_collected, legacy_collected)

    @pytest.mark.anyio
    async def test_dell_r650_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        installed_legacy = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "dell_r650" / "fixture.yml", host="192.0.2.71"
        )
        data_raw, data_new_schema, model_schema_dir = await rawCollector.dataCollector(
            "192.0.2.71", "readonly", "fixture-not-a-real-secret", str(LEGACY_REFERENCE_DIR) + "/", "info"
        )
        legacy_collected = dataReconstructor(data_raw, data_new_schema, model_schema_dir, "192.0.2.71", "info")

        installed_v2 = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "dell_r650" / "fixture.yml", host="192.0.2.71"
        )
        common = load_schema_file(MIGRATED_DIR / "Common.yml")
        fetch = _make_fetch(installed_v2)
        fast = await collect_v2_target(common, fetch=fetch, lane="fast")
        slow = await collect_v2_target(common, fetch=fetch, lane="slow")
        v2_collected = {**fast, **slow}

        _assert_collected_data_equivalent(v2_collected, legacy_collected)


class TestYAMLOnlyExtensibility:
    @pytest.mark.anyio
    async def test_previously_unknown_vendor_collects_via_yaml_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "schema_extensibility" / "fixture.yml", host="192.0.2.80"
        )
        common = load_schema_file(EXTENSIBILITY_SCHEMAS_DIR / "Common.yml")
        fetch = _make_fetch(installed)
        fast = await collect_v2_target(common, fetch=fetch, lane="fast")
        slow = await collect_v2_target(common, fetch=fetch, lane="slow")
        collected = {**fast, **slow}

        assert collected["Common"][0]["Name"] == "Example System"
        assert collected["Common"][0]["CustomField"] == "custom-value-42"
        assert collected["Widget"][0]["Name"] == "Widget 1"
        assert collected["Widget"][0]["Status"] == {"State": "Enabled", "Health": "OK"}
        assert collected["Widget"][0]["SpeedRpm"] == 1200.0

    @pytest.mark.anyio
    async def test_new_field_requires_only_yaml_change(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Adds one new field to a COPY of the vendor schema (simulating a
        maintainer's YAML-only edit) and confirms it is picked up with zero
        change to executor.py/bootstrap.py/pipeline.py."""
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "schema_extensibility" / "fixture.yml", host="192.0.2.81"
        )
        common = load_schema_file(EXTENSIBILITY_SCHEMAS_DIR / "Common.yml")
        vendor_schema = common.model_schemas[0].schema
        assert isinstance(vendor_schema, VendorModelSchemaV2)

        # Simulate "add one Fields entry" via the already-parsed model (proves
        # the executor has zero special-casing per field name — any new field
        # just works), then re-extract with the mutated component.
        from redfish_collector.core.schema.models import ComponentDef, FieldDef, SelectorDef

        common_component = vendor_schema.components["Common"]
        mutated_component = ComponentDef(
            records_resource=common_component.records_resource,
            records_select=common_component.records_select,
            identity_select=common_component.identity_select,
            fields={**common_component.fields, "Manufacturer": FieldDef(type="string", select=(SelectorDef(path="$.Manufacturer"),))},
        )

        fetch = _make_fetch(installed)
        fast = await collect_v2_target(common, fetch=fetch, lane="fast")
        from redfish_collector.core.schema.executor import _extract_from_records
        resources_common = None  # not needed: re-derive via collect_v2_resources directly below
        from redfish_collector.core.schema.pipeline import collect_v2_resources
        resources = await collect_v2_resources(vendor_schema, lane_resources=("Common",), fetch=fetch, context={"system_id": "1"})
        # NOTE: context system_id is unused by URI already resolved during collect_v2_target's
        # bootstrap; this direct call re-executes Common's object strategy which is idempotent
        # against the fixture, so it is safe to call again for this isolated assertion.
        result = _extract_from_records(mutated_component, resources["Common"], missing_value=vendor_schema.missing_value)
        assert result[0]["Manufacturer"] == "ExampleVendor"
        assert result[0]["CustomField"] == "custom-value-42"  # original field still present, unaffected


class TestBootstrapDedupAcrossLanes:
    """`research.md` §C: bootstrap discovery + model selection happen once
    per authenticated cycle, and the bootstrap System body is reused as
    Fast's Common resource instead of being fetched twice. Proves the
    refresh-cycle's actual calling convention (`bootstrap_and_select()`
    once, then `collect_v2_target(..., bootstrap_ctx=..., selected_schema=
    ..., system_obj_for_reuse=...)` per lane) produces the minimal exact
    fetch set — not merely that output is unchanged (already covered by
    `TestMigratedSchemasMatchGolden`)."""

    @pytest.mark.anyio
    async def test_shared_bootstrap_fetches_service_root_and_system_exactly_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.72"
        )
        common = load_schema_file(MIGRATED_DIR / "Common.yml")
        fetch = _make_fetch(installed)

        bootstrap_ctx, system_obj, schema = await bootstrap_and_select(common, fetch)
        system_uri = bootstrap_ctx["system_uri"]

        fast = await collect_v2_target(
            common, fetch=fetch, lane="fast",
            bootstrap_ctx=bootstrap_ctx, selected_schema=schema, system_obj_for_reuse=system_obj,
        )
        slow = await collect_v2_target(
            common, fetch=fetch, lane="slow", bootstrap_ctx=bootstrap_ctx, selected_schema=schema,
        )

        assert fast["Common"] and slow  # both lanes still produced real output
        service_root_calls = installed.call_log.count(common.bootstrap.service_root_uri)
        system_uri_calls = installed.call_log.count(system_uri)
        assert service_root_calls == 1, f"expected one Service Root fetch total, saw {service_root_calls}"
        # exactly one: the bootstrap discovery fetch itself. Fast's Common
        # resource (which resolves to this same URI) must reuse that body
        # rather than issuing a second GET, and Slow never references
        # Common at all (Fast/Slow are non-overlapping by schema-load-time
        # validation), so no further fetch of this URI is expected.
        assert system_uri_calls == 1, f"expected exactly one System fetch total, saw {system_uri_calls}"

    @pytest.mark.anyio
    async def test_second_fast_generation_refetches_system_but_not_bootstrap(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A later Fast generation within the same cycle may refetch the
        System URI for freshness, but must not repeat Service Root/Systems-
        collection discovery (`research.md` §C)."""
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.73"
        )
        common = load_schema_file(MIGRATED_DIR / "Common.yml")
        fetch = _make_fetch(installed)

        bootstrap_ctx, system_obj, schema = await bootstrap_and_select(common, fetch)
        system_uri = bootstrap_ctx["system_uri"]

        await collect_v2_target(
            common, fetch=fetch, lane="fast",
            bootstrap_ctx=bootstrap_ctx, selected_schema=schema, system_obj_for_reuse=system_obj,
        )
        # Second Fast generation: no system_obj_for_reuse this time — must
        # genuinely refetch the System URI for freshness.
        await collect_v2_target(
            common, fetch=fetch, lane="fast", bootstrap_ctx=bootstrap_ctx, selected_schema=schema,
        )

        assert installed.call_log.count(common.bootstrap.service_root_uri) == 1
        assert installed.call_log.count(system_uri) == 2  # bootstrap's own fetch + the second Fast generation's
