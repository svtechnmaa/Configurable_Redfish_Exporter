"""T015: generic v2 execution tests (SC-015)."""

from __future__ import annotations

import pytest

from redfish_collector.core.schema.executor import (
    ExecutorError,
    execute_children,
    execute_resource,
    extract_component,
)
from redfish_collector.core.schema.models import ComponentDef, FieldDef, ResourceDef, SelectorDef, StrategyDef, TransformDef


def _fetch_from(routes: dict[str, object]):
    async def fetch(url: str):
        if url not in routes:
            raise ExecutorError(f"no route for {url}")
        return routes[url]

    return fetch


class TestObjectStrategy:
    @pytest.mark.anyio
    async def test_uri_template_rendered_from_context(self) -> None:
        resource = ResourceDef(
            name="Common",
            strategies=(StrategyDef(id="main", kind="object", uri_template="/redfish/v1/Systems/{{ system_id }}"),),
        )
        fetch = _fetch_from({"/redfish/v1/Systems/1": {"Id": "1", "Manufacturer": "HPE", "@odata.id": "x"}})
        records = await execute_resource(resource, fetch=fetch, context={"system_id": "1"}, resource_raw_by_name={})
        assert len(records) == 1
        # Raw body kept as-is (not @odata-stripped) — a parent's @odata.id
        # links must survive for a Children strategy to resolve later.
        assert records[0].raw == {"Id": "1", "Manufacturer": "HPE", "@odata.id": "x"}


class TestCollectionStrategy:
    @pytest.mark.anyio
    async def test_collection_fetches_each_member_link(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(
                    id="main", kind="collection", uri_template="/Processors",
                    members='$.Members[*]."@odata.id"',
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Processors": {"Members": [{"@odata.id": "/Processors/1"}, {"@odata.id": "/Processors/2"}]},
                "/Processors/1": {"Id": "1", "TotalCores": 8},
                "/Processors/2": {"Id": "2", "TotalCores": 16},
            }
        )
        records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})
        assert [r.raw["Id"] for r in records] == ["1", "2"]


class TestInlineCollection:
    @pytest.mark.anyio
    async def test_inline_collection_reads_parent_body_no_fetch(self) -> None:
        resource = ResourceDef(
            name="Drives",
            strategies=(StrategyDef(id="main", kind="inline-collection", members="$.Drives[*]"),),
        )
        parent_body = {"Drives": [{"Id": "d1"}, {"Id": "d2"}]}

        async def fetch(_url: str):
            raise AssertionError("inline-collection must not fetch")

        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={}, parent_body=parent_body
        )
        assert [r.raw["Id"] for r in records] == ["d1", "d2"]

    @pytest.mark.anyio
    async def test_inline_member_with_own_odata_id_is_kept_not_fetched(self) -> None:
        # iLO5/iDRAC inline Thermal/Power members carry a fragment self-link
        # (`.../Thermal#/Fans/0`). Fetching it drops the fragment and returns
        # the whole parent, so every fan became `Name: Thermal` with no reading.
        resource = ResourceDef(
            name="Thermal.Fans",
            strategies=(StrategyDef(id="main", kind="inline-collection", members="$.Fans[*]"),),
        )
        fans = [
            {"@odata.id": "/redfish/v1/Chassis/1/Thermal#/Fans/0", "MemberId": "0", "Name": "Fan 1", "Reading": 30},
            {"@odata.id": "/redfish/v1/Chassis/1/Thermal#/Fans/1", "MemberId": "1", "Name": "Fan 2", "Reading": 31},
        ]

        async def fetch(_url: str):
            raise AssertionError("inline member with data must not be fetched")

        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={}, parent_body={"Fans": fans}
        )
        assert [r.raw for r in records] == fans

    @pytest.mark.anyio
    async def test_inline_member_that_is_only_a_link_is_still_fetched(self) -> None:
        resource = ResourceDef(
            name="Drives",
            strategies=(StrategyDef(id="main", kind="inline-collection", members="$.Drives[*]"),),
        )
        fetch = _fetch_from({"/Drives/1": {"Id": "d1"}, "/Drives/2": {"Id": "d2"}})
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            parent_body={"Drives": [{"@odata.id": "/Drives/1"}, {"@odata.id": "/Drives/2", "@Redfish.Deprecated": "x"}]},
        )
        assert [r.raw for r in records] == [{"Id": "d1"}, {"Id": "d2"}]


class TestOrderedStrategiesAndFallback:
    @pytest.mark.anyio
    async def test_first_successful_strategy_wins_no_second_attempt_needed(self) -> None:
        resource = ResourceDef(
            name="Thing",
            strategies=(
                StrategyDef(id="broken", kind="object", uri_template="/broken"),
                StrategyDef(id="fallback", kind="object", uri_template="/works"),
            ),
        )
        fetch = _fetch_from({"/works": {"Id": "ok"}})
        records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})
        assert records[0].raw == {"Id": "ok"}

    @pytest.mark.anyio
    async def test_every_strategy_failing_raises_executor_error(self) -> None:
        resource = ResourceDef(name="Thing", strategies=(StrategyDef(id="only", kind="object", uri_template="/gone"),))
        fetch = _fetch_from({})
        with pytest.raises(ExecutorError):
            await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})


class TestWhenGating:
    @pytest.mark.anyio
    async def test_when_mismatch_skips_to_next_strategy(self) -> None:
        resource = ResourceDef(
            name="Thing",
            strategies=(
                StrategyDef(id="conditional", kind="object", uri_template="/root", when_path="$.Type", when_equals="Wrong"),
                StrategyDef(id="fallback", kind="object", uri_template="/root2"),
            ),
        )
        fetch = _fetch_from({"/root": {"Type": "Actual"}, "/root2": {"Id": "fallback-hit"}})
        records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})
        assert records[0].raw["Id"] == "fallback-hit"

    @pytest.mark.anyio
    async def test_when_match_uses_that_strategy(self) -> None:
        resource = ResourceDef(
            name="Thing",
            strategies=(StrategyDef(id="conditional", kind="object", uri_template="/root", when_path="$.Type", when_equals="Actual"),),
        )
        fetch = _fetch_from({"/root": {"Type": "Actual", "Id": "matched"}})
        records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})
        assert records[0].raw["Id"] == "matched"


class TestURIFromResource:
    @pytest.mark.anyio
    async def test_uri_derived_from_earlier_resource_body(self) -> None:
        resource = ResourceDef(
            name="Telemetry",
            strategies=(StrategyDef(id="main", kind="object", uri_from_resource="ServiceRoot", uri_from_path="$.TelemetryUri"),),
        )
        fetch = _fetch_from({"/telemetry/actual": {"Id": "telemetry-obj"}})
        earlier = {"ServiceRoot": {"TelemetryUri": "/telemetry/actual"}}
        records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name=earlier)
        assert records[0].raw["Id"] == "telemetry-obj"


class TestChildrenLineage:
    @pytest.mark.anyio
    async def test_children_populated_per_parent_record_not_merged(self) -> None:
        array_controller = ResourceDef(
            name="ArrayController",
            strategies=(
                StrategyDef(
                    id="main", kind="collection", uri_template="/Storage", members='$.Members[*]."@odata.id"',
                    children={
                        "PhysicalDrive": ResourceDef(
                            name="PhysicalDrive",
                            strategies=(StrategyDef(id="main", kind="inline-collection", members="$.Drives[*]"),),
                        )
                    },
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Storage": {"Members": [{"@odata.id": "/Storage/AC1"}, {"@odata.id": "/Storage/AC2"}]},
                "/Storage/AC1": {"Id": "AC1", "Drives": [{"Id": "d1"}]},
                "/Storage/AC2": {"Id": "AC2", "Drives": [{"Id": "d2"}, {"Id": "d3"}]},
            }
        )
        records = await execute_resource(array_controller, fetch=fetch, context={}, resource_raw_by_name={})
        await execute_children(array_controller, records, fetch=fetch, context={}, resource_raw_by_name={}, telemetry_reducer=None, max_depth=4)
        ac1, ac2 = records
        assert [d.raw["Id"] for d in ac1.children["PhysicalDrive"]] == ["d1"]
        assert [d.raw["Id"] for d in ac2.children["PhysicalDrive"]] == ["d2", "d3"]

    @pytest.mark.anyio
    async def test_max_depth_stops_further_recursion(self) -> None:
        leaf = ResourceDef(name="Leaf", strategies=(StrategyDef(id="main", kind="object", uri_template="/leaf"),))
        mid = ResourceDef(
            name="Mid",
            strategies=(StrategyDef(id="main", kind="object", uri_template="/mid", children={"Leaf": leaf}),),
        )
        top = ResourceDef(
            name="Top",
            strategies=(StrategyDef(id="main", kind="object", uri_template="/top", children={"Mid": mid}),),
        )
        fetch = _fetch_from({"/top": {"Id": "top"}, "/mid": {"Id": "mid"}, "/leaf": {"Id": "leaf"}})
        records = await execute_resource(top, fetch=fetch, context={}, resource_raw_by_name={})
        await execute_children(top, records, fetch=fetch, context={}, resource_raw_by_name={}, telemetry_reducer=None, max_depth=1)
        assert "Mid" in records[0].children
        # depth=1 populated Mid, but recursion into Mid's own children (depth=2) must not run.
        assert records[0].children["Mid"][0].children == {}


class TestCaptureAndParentPathForChildCollections:
    """Contract §4: `Capture` (per-fetched-object values available only to
    that record's OWN children) and `URIFrom.ParentPath` as a URI source
    for a CHILD strategy of any `Kind` (not only `inline-collection`) are
    both documented but were previously unimplemented in the executor —
    `Capture` was parsed by the loader and simply never consumed, and
    `URIFrom.ParentPath` only worked inside the special-cased
    `inline-collection` branch. Needed for vendor schemas whose child
    resource (e.g. per-controller physical drives) is a SEPARATE fetch
    templated from the parent record's own Id, not inline data."""

    @pytest.mark.anyio
    async def test_parent_capture_feeds_child_uri_template(self) -> None:
        array_controller = ResourceDef(
            name="ArrayController",
            strategies=(
                StrategyDef(
                    id="main", kind="collection", uri_template="/Storage", members='$.Members[*]."@odata.id"',
                    capture={"controller_id": "$.Id"},
                    children={
                        "PhysicalDrive": ResourceDef(
                            name="PhysicalDrive",
                            strategies=(
                                StrategyDef(
                                    id="main", kind="collection",
                                    uri_template="/Storage/{{ controller_id }}/DiskDrives",
                                    members='$.Members[*]."@odata.id"',
                                ),
                            ),
                        )
                    },
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Storage": {"Members": [{"@odata.id": "/Storage/0"}, {"@odata.id": "/Storage/1"}]},
                "/Storage/0": {"Id": "0"},
                "/Storage/1": {"Id": "1"},
                "/Storage/0/DiskDrives": {"Members": [{"@odata.id": "/Storage/0/DiskDrives/d1"}]},
                "/Storage/1/DiskDrives": {"Members": [{"@odata.id": "/Storage/1/DiskDrives/d2"}]},
                "/Storage/0/DiskDrives/d1": {"Id": "d1"},
                "/Storage/1/DiskDrives/d2": {"Id": "d2"},
            }
        )
        records = await execute_resource(array_controller, fetch=fetch, context={}, resource_raw_by_name={})
        await execute_children(array_controller, records, fetch=fetch, context={}, resource_raw_by_name={}, telemetry_reducer=None, max_depth=4)
        ac0, ac1 = records
        assert [d.raw["Id"] for d in ac0.children["PhysicalDrive"]] == ["d1"]
        assert [d.raw["Id"] for d in ac1.children["PhysicalDrive"]] == ["d2"]

    @pytest.mark.anyio
    async def test_capture_is_scoped_to_owning_record_only_not_leaked_to_siblings(self) -> None:
        """Each ArrayController member's own `controller_id` capture must
        resolve independently for its own children — never a stale/wrong
        sibling's value, and never visible outside that record's subtree
        (proven here by both controllers correctly reaching their OWN
        DiskDrives URI, not e.g. both reaching controller 0's)."""
        array_controller = ResourceDef(
            name="ArrayController",
            strategies=(
                StrategyDef(
                    id="main", kind="collection", uri_template="/Storage", members='$.Members[*]."@odata.id"',
                    capture={"controller_id": "$.Id"},
                    children={
                        "PhysicalDrive": ResourceDef(
                            name="PhysicalDrive",
                            strategies=(
                                StrategyDef(id="main", kind="object", uri_template="/Storage/{{ controller_id }}/OnlyDrive"),
                            ),
                        )
                    },
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Storage": {"Members": [{"@odata.id": "/Storage/A"}, {"@odata.id": "/Storage/B"}]},
                "/Storage/A": {"Id": "A"},
                "/Storage/B": {"Id": "B"},
                "/Storage/A/OnlyDrive": {"Id": "drive-of-A"},
                "/Storage/B/OnlyDrive": {"Id": "drive-of-B"},
            }
        )
        records = await execute_resource(array_controller, fetch=fetch, context={}, resource_raw_by_name={})
        await execute_children(array_controller, records, fetch=fetch, context={}, resource_raw_by_name={}, telemetry_reducer=None, max_depth=4)
        a, b = records
        assert a.children["PhysicalDrive"][0].raw["Id"] == "drive-of-A"
        assert b.children["PhysicalDrive"][0].raw["Id"] == "drive-of-B"

    @pytest.mark.anyio
    async def test_uri_from_parent_path_resolves_a_non_inline_collection_child(self) -> None:
        parent = ResourceDef(
            name="Chassis",
            strategies=(
                StrategyDef(
                    id="main", kind="object", uri_template="/Chassis/1",
                    children={
                        "PowerSupply": ResourceDef(
                            name="PowerSupply",
                            strategies=(
                                StrategyDef(id="main", kind="collection", uri_from_parent_path="$.Links.PowerSupplies", members='$.Members[*]."@odata.id"'),
                            ),
                        )
                    },
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Chassis/1": {"Id": "1", "Links": {"PowerSupplies": "/Chassis/1/PowerSupplies"}},
                "/Chassis/1/PowerSupplies": {"Members": [{"@odata.id": "/Chassis/1/PowerSupplies/0"}]},
                "/Chassis/1/PowerSupplies/0": {"Id": "0"},
            }
        )
        records = await execute_resource(parent, fetch=fetch, context={}, resource_raw_by_name={})
        await execute_children(parent, records, fetch=fetch, context={}, resource_raw_by_name={}, telemetry_reducer=None, max_depth=4)
        assert [p.raw["Id"] for p in records[0].children["PowerSupply"]] == ["0"]

    @pytest.mark.anyio
    async def test_uri_from_parent_path_forbidden_on_top_level_resource(self) -> None:
        top = ResourceDef(
            name="Top",
            strategies=(StrategyDef(id="main", kind="object", uri_from_parent_path="$.whatever"),),
        )
        with pytest.raises(ExecutorError):
            await execute_resource(top, fetch=_fetch_from({}), context={}, resource_raw_by_name={})


class TestTelemetryDelegation:
    @pytest.mark.anyio
    async def test_telemetry_reports_strategy_delegates_to_injected_reducer(self) -> None:
        resource = ResourceDef(
            name="CPUUtilTelemetry",
            strategies=(
                StrategyDef(
                    id="telemetry", kind="telemetry-reports",
                    uri_from_capture="telemetry_service",
                    reports_collection_path="$.MetricReports",
                    report_allow_list=(".*",),
                    report_id_path="$.Id",
                    report_timestamp_path="$.Timestamp",
                    report_values_path="$.MetricValues[*]",
                    report_metric_id_path="$.MetricId",
                    report_metric_property_path="$.MetricProperty",
                    report_metric_value_path="$.MetricValue",
                ),
            ),
        )

        async def stub_reducer(strategy, telemetry_service_body, fetch):
            assert telemetry_service_body == {"Id": "TelemetryService"}
            return [{"MetricId": "CPUUtil", "MetricValue": 42}]

        fetch = _fetch_from({"/redfish/v1/TelemetryService": {"Id": "TelemetryService"}})
        records = await execute_resource(
            resource, fetch=fetch, context={"telemetry_service": "/redfish/v1/TelemetryService"},
            resource_raw_by_name={}, telemetry_reducer=stub_reducer,
        )
        assert records[0].raw == {"MetricId": "CPUUtil", "MetricValue": 42}

    @pytest.mark.anyio
    async def test_missing_reducer_fails_cleanly(self) -> None:
        resource = ResourceDef(
            name="T", strategies=(StrategyDef(id="t", kind="telemetry-reports", uri_from_capture="telemetry_service"),)
        )
        fetch = _fetch_from({"/ts": {}})
        with pytest.raises(ExecutorError):
            await execute_resource(resource, fetch=fetch, context={"telemetry_service": "/ts"}, resource_raw_by_name={})


class TestComponentFieldExtraction:
    def test_object_component_extracts_fields_with_transform_and_status(self) -> None:
        from redfish_collector.core.schema.executor import ExecutedRecord

        resources = {
            "Common": [
                ExecutedRecord(raw={"Id": "1", "Name": "Sys", "PowerWatts": "150.4", "Status": {"State": "Enabled"}})
            ]
        }
        component = ComponentDef(
            records_resource="Common",
            records_select="object",
            identity_select=("$.Id",),
            fields={
                "Name": FieldDef(type="string", select=(SelectorDef(path="$.Name"),)),
                "PowerWatts": FieldDef(
                    type="number",
                    select=(SelectorDef(path="$.PowerWatts", transforms=(TransformDef(op="to-number"),)),),
                ),
                "Status": FieldDef(type="status", select=(SelectorDef(path="$.Status"),)),
            },
        )
        result = extract_component(component, resources=resources, missing_value="Unknown")
        assert result == [
            {"Id": "1", "Name": "Sys", "PowerWatts": 150.4, "Status": {"State": "Enabled", "Health": "Unknown"}}
        ]

    def test_missing_value_used_when_every_selector_fails(self) -> None:
        from redfish_collector.core.schema.executor import ExecutedRecord

        resources = {"Common": [ExecutedRecord(raw={"Id": "1"})]}
        component = ComponentDef(
            records_resource="Common",
            records_select="object",
            identity_select=("$.Id",),
            fields={"Missing": FieldDef(type="string", select=(SelectorDef(path="$.NoSuchField"),))},
        )
        result = extract_component(component, resources=resources, missing_value="Unknown")
        assert result[0]["Missing"] == "Unknown"

    def test_members_component_produces_one_record_per_member(self) -> None:
        from redfish_collector.core.schema.executor import ExecutedRecord

        resources = {"Processors": [ExecutedRecord(raw={"Id": "1"}), ExecutedRecord(raw={"Id": "2"})]}
        component = ComponentDef(
            records_resource="Processors", records_select="members", identity_select=("$.Id",), fields={}
        )
        result = extract_component(component, resources=resources, missing_value="Unknown")
        assert [r["Id"] for r in result] == ["1", "2"]
