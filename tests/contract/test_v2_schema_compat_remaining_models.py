"""T020 follow-up: fixture-driven coverage for the 5 shipped vendor models
that `test_v2_schema_compat.py::TestMigratedSchemasMatchGolden` does not yet
cover (only HPE Gen11 and Dell R650 had a golden fixture there).

Recoverability of a genuine pre-migration v1 schema (checked via
`git show <baseline_commit>:<path>`, `baseline_commit` from
`tests/fixtures/legacy_source_manifest.json`):

  * HPEProLiantGen9, HPEProLiantGen10, DellPowerEdgeR630, DellPowerEdgeR6515:
    a real, non-empty v1 file exists at the baseline commit (frozen into
    `tests/fixtures/legacy_reference_schemas/schemas/` alongside the
    Gen11/R650 copies already there) -> these get genuine legacy-v1-vs-v2
    equivalence tests, `TestMigratedSchemasMatchGoldenRemainingModels`.
  * DellPowerEdgeR750: the file at the baseline commit is an EMPTY placeholder
    blob (git hash `e69de29bb2d1d6434b8b29ae775ad8c2e48c5391`, zero bytes) —
    there is no v1 form to recover, so R750 gets a v2-only structural test,
    `TestR750V2OnlyStructural`, in the same shape as
    `test_v2_schema_compat.py::TestYAMLOnlyExtensibility`.

A confirmed, pre-existing behavioral note (found empirically while building
these tests, via a throwaway diagnostic run of the real `dataReconstructor`
against each frozen legacy schema): the shipped v1 Power JSONPaths are buggy
in the SAME way documented for R650 in `test_v2_schema_compat.py`
(`$.Power.PowerSupplies[*].MemberId`/`$.Power[*].Id`-style paths that never
match the real list-wrapped raw Power value), for Gen9, R630, AND R6515 —
so `dataReconstructor` never emits a "Power" key at all for those three
models (verified directly, not assumed). HPEProLiantGen10's v1 file's
PowerSupplies path is NOT buggy (`$.Power[*].PowerSupplies[*].MemberId`,
correctly placed) so legacy Gen10 DOES emit "Power" with real PowerSupplies
data — but its PowerControl path (`$.Power.PowerControl[*].MemberId`,
missing an "[*]" after "Power", the same bug HPEProLiantGen11.yml's v2
migration comment documents) never matches, so legacy Gen10's Power never
has a PowerControl key either.

The already-migrated v2 production schemas (which this task must not edit)
do not uniformly preserve these v1 gaps the way R650's v2 schema explicitly
does (R650 omits `Components.Power` entirely to match legacy's total
absence byte-for-byte): HPEProLiantGen9/DellPowerEdgeR630/DellPowerEdgeR6515's
v2 schemas all define a real, working `Components.Power` (Select: object +
members), so v2 now produces genuine PowerSupplies+PowerControl data for
those three models where legacy produced none at all; HPEProLiantGen10's v2
schema defines a working PowerControl child that legacy never populated
(legacy Gen10 only ever populates PowerSupplies). This is a genuine,
verified metrics-shape enhancement/behavior change already present in the
already-migrated production schemas (not introduced by this test task, and
out of scope to "fix" here — CLAUDE.md forbids editing
`templates/schemas/*.yml` in this test-coverage-only task) — flagged
explicitly rather than silently trimmed or hidden by the equivalence
assertions below. Every OTHER component (Common, MemoryDIMM, Processor,
Thermal) is still asserted strictly field-for-field equal to legacy, exactly
like `TestMigratedSchemasMatchGolden`. Since PR #44 (issue #43), legacy
ArrayController/EthernetInterface are canonical Storage/NetworkAdapter:
Storage (incl. PhysicalDrive) must preserve every legacy field and value,
NetworkAdapter must carry PhysicalPort records.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.dataReconstruction import dataReconstructor
from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.models import CommonSchemaV2
from redfish_collector.core.schema.pipeline import collect_v2_target
from fixture_transport import install_fixture_transport

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates"
LEGACY_REFERENCE_DIR = REPO_ROOT / "tests" / "fixtures" / "legacy_reference_schemas"
MIGRATED_DIR = TEMPLATES_DIR / "schemas"
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"


def _make_fetch(installed):
    async def fetch(url: str):
        session = installed.session_factory()
        async with session.get(url) as resp:
            resp.raise_for_status()
            return await resp.json()

    return fetch


def _assert_components_equivalent(v2_collected: dict, legacy_collected: dict, components: list[str]) -> None:
    """Strict field-for-field equality for exactly the given component keys
    (a deliberate subset of `set(v2_collected)`/`set(legacy_collected)` —
    unlike `test_v2_schema_compat.py`'s helper of the same shape, this one
    does NOT require the full key sets to match, because for these models
    "Power" is a documented, verified exception handled separately by each
    test below rather than folded into a blanket set-equality check)."""
    for component in components:
        assert component in legacy_collected, f"legacy_collected missing expected component {component!r}"
        assert component in v2_collected, f"v2_collected missing expected component {component!r}"
        assert v2_collected[component] == legacy_collected[component], f"component {component!r} diverged"


async def _run_legacy(fixture_path: Path, host: str, monkeypatch: pytest.MonkeyPatch) -> dict:
    install_fixture_transport(monkeypatch, rawCollector, fixture_path, host=host)
    data_raw, data_new_schema, model_schema_dir = await rawCollector.dataCollector(
        host, "readonly", "fixture-not-a-real-secret", str(LEGACY_REFERENCE_DIR) + "/", "info"
    )
    return dataReconstructor(data_raw, data_new_schema, model_schema_dir, host, "info")


async def _run_v2(fixture_path: Path, host: str, monkeypatch: pytest.MonkeyPatch) -> dict:
    installed = install_fixture_transport(monkeypatch, rawCollector, fixture_path, host=host)
    common = load_schema_file(MIGRATED_DIR / "Common.yml")
    assert isinstance(common, CommonSchemaV2)
    fetch = _make_fetch(installed)
    fast = await collect_v2_target(common, fetch=fetch, lane="fast")
    slow = await collect_v2_target(common, fetch=fetch, lane="slow")
    return {**fast, **slow}


_STANDARD_COMPONENTS = [
    "Common", "MemoryDIMM", "Processor", "Thermal",
]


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


class TestMigratedSchemasMatchGoldenRemainingModels:
    """Genuine legacy-v1-vs-v2 equivalence tests for the 4 models with a
    real, recovered pre-migration v1 schema: HPEProLiantGen9, HPEProLiantGen10,
    DellPowerEdgeR630, DellPowerEdgeR6515."""

    @pytest.mark.anyio
    async def test_hpe_gen10_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fixture_path = REDFISH_FIXTURES_DIR / "hpe_gen10" / "fixture.yml"
        legacy_collected = await _run_legacy(fixture_path, "192.0.2.90", monkeypatch)
        v2_collected = await _run_v2(fixture_path, "192.0.2.90", monkeypatch)

        _assert_components_equivalent(v2_collected, legacy_collected, _STANDARD_COMPONENTS)
        _assert_canonical_storage_network(v2_collected, legacy_collected)

        # HPE quirk: the ArrayController member's URL leaf ("0") differs from
        # its own response body's Id ("ArrayController-1"), which is what the
        # schema's Capture (and the identity JSONPath "$.Id") actually use —
        # not the URL segment. Assert directly against both, so a regression
        # to "derive the id from the URL" would fail loudly here.
        url_leaf = "0"
        [array_controller] = v2_collected["Storage"]
        assert array_controller["Id"] == "ArrayController-1"
        assert array_controller["Id"] != url_leaf

        # Power: legacy only ever populates PowerSupplies (its PowerControl
        # JSONPath has the same missing-"[*]" bug documented for Gen11); v2's
        # Power additionally defines a genuinely-working PowerControl child
        # (a verified, pre-existing behavior difference in the already-
        # migrated production schema — see module docstring). Compare
        # PowerSupplies strictly (trimming the same documented inert Id/Name
        # keys Gen11's own test trims), and only assert PowerControl is
        # present and well-formed on the v2 side.
        assert "Power" in legacy_collected
        assert "Power" in v2_collected
        [legacy_power] = legacy_collected["Power"]
        [v2_power] = v2_collected["Power"]
        assert "PowerControl" not in legacy_power
        assert legacy_power["PowerSupplies"] == v2_power["PowerSupplies"]
        assert v2_power["PowerControl"], "v2 Power.PowerControl expected non-empty (documented v2-only addition)"
        [power_control] = v2_power["PowerControl"]
        assert power_control["PowerCapacityWatts"] == 1600
        assert power_control["PowerConsumedWatts"] == 430

    @pytest.mark.anyio
    async def test_hpe_gen9_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fixture_path = REDFISH_FIXTURES_DIR / "hpe_gen9" / "fixture.yml"
        legacy_collected = await _run_legacy(fixture_path, "192.0.2.91", monkeypatch)
        v2_collected = await _run_v2(fixture_path, "192.0.2.91", monkeypatch)

        _assert_components_equivalent(v2_collected, legacy_collected, _STANDARD_COMPONENTS)
        _assert_canonical_storage_network(v2_collected, legacy_collected)

        # Same HPE quirk as Gen10: URL leaf ("0") != response body Id.
        url_leaf = "0"
        [array_controller] = v2_collected["Storage"]
        assert array_controller["Id"] == "ArrayController-1"
        assert array_controller["Id"] != url_leaf

        # Power: legacy Gen9's own JSONPath ("$.Power[*].Id", never descending
        # into ".PowerSupplies"/".PowerControl" at all) never matches
        # anything, so legacy never emits a "Power" key whatsoever (verified
        # directly against the frozen v1 schema, not assumed) — a stronger
        # version of the same class of bug R650 documents. v2's Power is a
        # genuinely-working addition; assert only its shape, not equivalence.
        assert "Power" not in legacy_collected
        assert "Power" in v2_collected
        [v2_power] = v2_collected["Power"]
        assert v2_power["PowerSupplies"], "v2 Power.PowerSupplies expected non-empty (documented v2-only addition)"
        assert v2_power["PowerControl"], "v2 Power.PowerControl expected non-empty (documented v2-only addition)"

    @pytest.mark.anyio
    async def test_dell_r630_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fixture_path = REDFISH_FIXTURES_DIR / "dell_r630" / "fixture.yml"
        legacy_collected = await _run_legacy(fixture_path, "192.0.2.92", monkeypatch)
        v2_collected = await _run_v2(fixture_path, "192.0.2.92", monkeypatch)

        _assert_components_equivalent(v2_collected, legacy_collected, _STANDARD_COMPONENTS)
        _assert_canonical_storage_network(v2_collected, legacy_collected)

        # Power: same documented v1 JSONPath bug as R650 ("$.Power.PowerSupplies
        # [*].MemberId", missing "[*]" after "Power") — legacy never emits a
        # "Power" key for R630 either (verified directly). v2's Power is a
        # genuinely-working addition here, unlike R650's v2 schema (which
        # deliberately omits Components.Power to preserve the bug).
        assert "Power" not in legacy_collected
        assert "Power" in v2_collected
        [v2_power] = v2_collected["Power"]
        assert v2_power["PowerSupplies"], "v2 Power.PowerSupplies expected non-empty (documented v2-only addition)"
        assert v2_power["PowerControl"], "v2 Power.PowerControl expected non-empty (documented v2-only addition)"

    @pytest.mark.anyio
    async def test_dell_r6515_v2_pipeline_matches_legacy_collecteddata(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fixture_path = REDFISH_FIXTURES_DIR / "dell_r6515" / "fixture.yml"
        legacy_collected = await _run_legacy(fixture_path, "192.0.2.93", monkeypatch)
        v2_collected = await _run_v2(fixture_path, "192.0.2.93", monkeypatch)

        _assert_components_equivalent(v2_collected, legacy_collected, _STANDARD_COMPONENTS)
        _assert_canonical_storage_network(v2_collected, legacy_collected)

        assert "Power" not in legacy_collected
        assert "Power" in v2_collected
        [v2_power] = v2_collected["Power"]
        assert v2_power["PowerSupplies"], "v2 Power.PowerSupplies expected non-empty (documented v2-only addition)"
        assert v2_power["PowerControl"], "v2 Power.PowerControl expected non-empty (documented v2-only addition)"


class TestR750V2OnlyStructural:
    """DellPowerEdgeR750 has no recoverable pre-migration v1 schema (empty
    placeholder blob at the frozen baseline commit — see module docstring),
    so this is a v2-only structural/reconstruction test, in the same shape
    as `test_v2_schema_compat.py::TestYAMLOnlyExtensibility`: bootstrap +
    select + `collect_v2_target` for both lanes against a realistic fixture,
    asserting every Fast/Slow resource this model's schema declares is
    actually collected with non-empty, correctly-shaped records."""

    @pytest.mark.anyio
    async def test_dell_r750_v2_pipeline_collects_every_declared_resource(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fixture_path = REDFISH_FIXTURES_DIR / "dell_r750" / "fixture.yml"
        installed = install_fixture_transport(monkeypatch, rawCollector, fixture_path, host="192.0.2.94")
        common = load_schema_file(MIGRATED_DIR / "Common.yml")
        assert isinstance(common, CommonSchemaV2)
        fetch = _make_fetch(installed)
        fast = await collect_v2_target(common, fetch=fetch, lane="fast")
        slow = await collect_v2_target(common, fetch=fetch, lane="slow")
        collected = {**fast, **slow}

        # Fast lane: Common only.
        assert set(fast) == {"Common"}
        [system] = collected["Common"]
        assert system["Id"] == "System.Embedded.1"
        assert system["Model"] == "PowerEdge R750"
        assert system["Manufacturer"] == "Dell Inc."
        assert system["SerialNumber"] == "SN-DELL-750-0001"
        assert system["Status"] == {"State": "Enabled", "Health": "OK"}

        # Slow lane: every resource DellPowerEdgeR750.yml declares.
        assert set(slow) == {
            "Storage", "MemoryDIMM", "NetworkAdapter", "Processor", "Thermal", "Power",
        }

        [controller] = collected["Storage"]
        assert controller["Id"] == "RAID.Integrated.1-1"
        assert controller["Model"] == "PERC H755"
        assert controller["Manufacturer"] == "Dell Inc."
        [drive] = controller["PhysicalDrive"]
        assert drive["Id"] == "Disk.Bay.0"
        assert drive["CapacityBytes"] == 1920000000000

        [dimm] = collected["MemoryDIMM"]
        assert dimm["Id"] == "DIMM.Socket.A1"
        assert dimm["CapacityMiB"] == 65536

        [adapter] = collected["NetworkAdapter"]
        assert adapter["Id"] == "NIC.Integrated.1"
        [port] = adapter["PhysicalPort"]
        assert port["Id"] == "NIC.Integrated.1-1"
        assert port["MACAddress"] == "02:00:00:00:20:75"

        [cpu] = collected["Processor"]
        assert cpu["Id"] == "CPU.Socket.1"
        assert cpu["TotalCores"] == 32

        [thermal] = collected["Thermal"]
        assert thermal["Fans"][0]["Name"] == "Fan1"
        assert thermal["Temperatures"][0]["ReadingCelsius"] == 48

        [power] = collected["Power"]
        assert power["PowerSupplies"][0]["PowerCapacityWatts"] == 1400
        assert power["PowerControl"][0]["PowerConsumedWatts"] == 780
