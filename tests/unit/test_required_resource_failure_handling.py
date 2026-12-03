"""`collect_v2_resources`'s top-level resource loop must honor the parsed
`Required` flag (`contracts/schema-format-contract.md` §5: "Optional
resource failure omits that resource"), not treat every resource failure as
lane-fatal regardless of what the schema declared.

Regression: `ResourceDef.required` was parsed by the loader but never read
anywhere downstream — an optional resource whose every strategy failed
raised `ExecutorError` straight out of `collect_v2_resources`, aborting the
whole lane (`TargetSelectionError`, Query=0) exactly as a required
resource's failure would.
"""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.schema.executor import ExecutorError
from redfish_collector.core.schema.models import (
    ComponentDef,
    FieldDef,
    ResourceDef,
    SelectorDef,
    StrategyDef,
    VendorModelSchemaV2,
)
from redfish_collector.core.schema.pipeline import collect_v2_resources


def _fetch_from(routes: dict[str, Any]):
    async def fetch(url: str) -> Any:
        if url not in routes:
            raise AssertionError(f"no synthetic route registered for {url!r}")
        return routes[url]

    return fetch


def _object_resource(name: str, uri: str, *, required: bool) -> ResourceDef:
    return ResourceDef(
        name=name, required=required,
        strategies=(StrategyDef(id="main", kind="object", uri_template=uri),),
    )


def _broken_resource(name: str, *, required: bool) -> ResourceDef:
    """A resource whose only strategy fails with a genuine `ExecutorError`
    (an unresolvable `URIFrom.Capture`) without ever touching `fetch` — a
    real network failure is a different, already-propagating error class
    and not what `Required`/optional-omission governs."""
    return ResourceDef(
        name=name, required=required,
        strategies=(StrategyDef(id="main", kind="object", uri_from_capture="nonexistent_capture"),),
    )


class TestOptionalResourceFailureIsOmittedNotLaneFatal:
    @pytest.mark.anyio
    async def test_optional_resource_failure_leaves_other_resources_collected(self) -> None:
        working = _object_resource("Working", "/working", required=False)
        broken_optional = _broken_resource("Broken", required=False)
        vendor_schema = VendorModelSchemaV2(
            path="fake", model="Fake Model", family=None,
            fast_resources=(), slow_resources=("Working", "Broken"),
            resources={"Working": working, "Broken": broken_optional},
            components={}, missing_value="Unknown",
        )
        fetch = _fetch_from({"/working": {"Id": "ok"}})

        resources = await collect_v2_resources(
            vendor_schema, lane_resources=("Working", "Broken"), fetch=fetch, context={},
        )

        assert resources["Working"][0].raw == {"Id": "ok"}
        # Omitted, not absent-and-uncollected, not a crash.
        assert resources["Broken"] == []

    @pytest.mark.anyio
    async def test_required_resource_failure_still_aborts_the_lane(self) -> None:
        """The pre-existing, correct behavior for a REQUIRED resource must
        be unchanged: its failure still propagates as `ExecutorError`."""
        broken_required = _broken_resource("Broken", required=True)
        vendor_schema = VendorModelSchemaV2(
            path="fake", model="Fake Model", family=None,
            fast_resources=(), slow_resources=("Broken",),
            resources={"Broken": broken_required},
            components={}, missing_value="Unknown",
        )
        fetch = _fetch_from({})

        with pytest.raises(ExecutorError):
            await collect_v2_resources(vendor_schema, lane_resources=("Broken",), fetch=fetch, context={})

    @pytest.mark.anyio
    async def test_optional_resource_failure_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        import logging

        broken_optional = _broken_resource("Broken", required=False)
        vendor_schema = VendorModelSchemaV2(
            path="fake", model="Fake Model", family=None,
            fast_resources=(), slow_resources=("Broken",),
            resources={"Broken": broken_optional},
            components={}, missing_value="Unknown",
        )
        fetch = _fetch_from({})

        with caplog.at_level(logging.WARNING, logger="redfish_collector.core.schema.pipeline"):
            await collect_v2_resources(vendor_schema, lane_resources=("Broken",), fetch=fetch, context={})

        assert any("Broken" in record.message for record in caplog.records)

    @pytest.mark.anyio
    async def test_component_extraction_treats_omitted_optional_resource_as_empty_not_a_crash(self) -> None:
        """The component-extraction layer (`extract_v2_components`,
        `_navigate`/`_extract_from_records`) must not choke on the empty
        list an omitted optional resource now leaves behind."""
        from redfish_collector.core.schema.pipeline import extract_v2_components

        broken_optional = _broken_resource("Broken", required=False)
        component = ComponentDef(
            records_resource="Broken",
            records_select="object",
            identity_select=("$.Id",),
            fields={"Name": FieldDef(type="string", select=(SelectorDef(path="$.Id"),))},
        )
        vendor_schema = VendorModelSchemaV2(
            path="fake", model="Fake Model", family=None,
            fast_resources=(), slow_resources=("Broken",),
            resources={"Broken": broken_optional},
            components={"Broken": component}, missing_value="Unknown",
        )
        fetch = _fetch_from({})

        resources = await collect_v2_resources(vendor_schema, lane_resources=("Broken",), fetch=fetch, context={})
        collected = extract_v2_components(vendor_schema, resources)
        assert collected["Broken"] == []
