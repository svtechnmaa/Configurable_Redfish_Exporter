"""`discover_bootstrap`'s optional `Bootstrap.Chassis` discovery
(`contracts/schema-format-contract.md` §1: "Optional capability; skipped
when the capture is absent").

Regression: a target whose ServiceRoot has no `Chassis` link previously
still triggered a real fetch — Jinja2 renders a captured Python `None` as
the literal string `"None"`, not `""`, so `chassis_collection_uri`'s
`{{ chassis_collection }}` template rendered to `"None"` and `fetch("None")`
was attempted, instead of chassis discovery being skipped as the contract
requires.
"""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.schema.bootstrap import discover_bootstrap
from redfish_collector.core.schema.models import BootstrapBlock, CommonSchemaV2, SafetyConfig


def _common_schema(**bootstrap_overrides: Any) -> CommonSchemaV2:
    bootstrap = BootstrapBlock(
        service_root_capture={
            "service_root": "$.Id",
            "systems_collection": '$.Systems."@odata.id"',
            "chassis_collection": '$.Chassis."@odata.id"',
        },
        system_capture={
            "system_id": "$.Id",
            "manufacturer": "$.Manufacturer",
            "model": "$.Model",
        },
        chassis_collection_uri="{{ chassis_collection }}",
        chassis_capture={"chassis_uri": "$.@odata.id"},
        **bootstrap_overrides,
    )
    return CommonSchemaV2(path="<test>", safety=SafetyConfig(), bootstrap=bootstrap, model_schemas=())


def _fetch_from(routes: dict[str, Any]):
    async def fetch(url: str) -> Any:
        if url not in routes:
            raise AssertionError(f"no synthetic route registered for {url!r}")
        return routes[url]

    return fetch


_SYSTEM_BODY = {
    "Id": "System.Embedded.1",
    "Manufacturer": "Dell Inc.",
    "Model": "PowerEdge R750",
}


class TestChassisLinkAbsent:
    @pytest.mark.anyio
    async def test_no_chassis_key_in_servicereroot_skips_discovery_without_fetching(self) -> None:
        common = _common_schema()
        routes = {
            "/redfish/v1/": {"Id": "RootService", "Systems": {"@odata.id": "/redfish/v1/Systems"}},
            "/redfish/v1/Systems": {"Members": [{"@odata.id": "/redfish/v1/Systems/System.Embedded.1"}]},
            "/redfish/v1/Systems/System.Embedded.1": _SYSTEM_BODY,
            # Deliberately NO route for "None" and NO /redfish/v1/Chassis
            # route — if the guard regresses, `fetch` raises AssertionError
            # for url == "None" instead of this test passing cleanly.
        }
        captures, _system_obj = await discover_bootstrap(common, _fetch_from(routes))
        assert "chassis_uri" not in captures
        assert captures["chassis_collection"] is None


class TestChassisLinkPresent:
    @pytest.mark.anyio
    async def test_chassis_uri_captured_from_a_distinct_collection_member(self) -> None:
        common = _common_schema()
        routes = {
            "/redfish/v1/": {
                "Id": "RootService",
                "Systems": {"@odata.id": "/redfish/v1/Systems"},
                "Chassis": {"@odata.id": "/redfish/v1/Chassis"},
            },
            "/redfish/v1/Systems": {"Members": [{"@odata.id": "/redfish/v1/Systems/System.Embedded.1"}]},
            "/redfish/v1/Systems/System.Embedded.1": _SYSTEM_BODY,
            "/redfish/v1/Chassis": {"Members": [{"@odata.id": "/redfish/v1/Chassis/Enclosure.Internal.0-1"}]},
        }
        captures, _system_obj = await discover_bootstrap(common, _fetch_from(routes))
        # The discovered chassis URI is genuinely different from `system_id`
        # — proving discovery, not a `/Chassis/{{ system_id }}` coincidence.
        assert captures["chassis_uri"] == "/redfish/v1/Chassis/Enclosure.Internal.0-1"
        assert captures["system_id"] == "System.Embedded.1"
        assert captures["chassis_uri"] != f"/redfish/v1/Chassis/{captures['system_id']}"
