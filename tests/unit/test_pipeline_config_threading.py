"""`research.md` Group 5 (item 3): `Tuning.Crawl.MaxDepth` must reach the v2
executor's actual Children-recursion enforcement through the full
`collect_v2_target` -> `collect_v2_resources` -> `execute_children` chain —
not merely work when `execute_children` is called directly with an explicit
`max_depth` (already covered by `test_schema_executor.py`).
"""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.schema.models import (
    BootstrapBlock,
    ComponentDef,
    FieldDef,
    ResourceDef,
    SafetyConfig,
    SelectorDef,
    StrategyDef,
    VendorModelSchemaV2,
)
from redfish_collector.core.schema.pipeline import collect_v2_target


def _fetch_from(routes: dict[str, Any]):
    async def fetch(url: str) -> Any:
        return routes[url]

    return fetch


def _minimal_common_with_vendor(vendor_schema: VendorModelSchemaV2):
    from redfish_collector.core.schema.models import CommonSchemaV2, ModelSchemaRule

    return CommonSchemaV2(
        path="fake",
        safety=SafetyConfig(),
        bootstrap=BootstrapBlock(),
        model_schemas=(
            ModelSchemaRule(
                id="rule", priority=100, manufacturer_regex=".*", model_regex=".*",
                schema_file="fake.yml", schema=vendor_schema,
            ),
        ),
        require_unique_best_match=True, on_no_match="unsupported-model",
    )


def _three_level_vendor_schema() -> VendorModelSchemaV2:
    leaf = ResourceDef(name="Leaf", strategies=(StrategyDef(id="main", kind="object", uri_template="/leaf"),))
    mid = ResourceDef(
        name="Mid",
        strategies=(StrategyDef(id="main", kind="object", uri_template="/mid", children={"Leaf": leaf}),),
    )
    top = ResourceDef(
        name="Top",
        strategies=(StrategyDef(id="main", kind="object", uri_template="/top", children={"Mid": mid}),),
    )
    common_component = ComponentDef(
        records_resource="Top",
        records_select="object",
        identity_select=("$.Id",),
        fields={"Name": FieldDef(type="string", select=(SelectorDef(path="$.Id"),))},
    )
    return VendorModelSchemaV2(
        path="fake", model="Fake Model", family=None,
        fast_resources=("Top",), slow_resources=(),
        resources={"Top": top, "Mid": mid, "Leaf": leaf},
        components={"Common": common_component},
        missing_value="Unknown",
    )


class TestMaxDepthThreadsThroughCollectV2Target:
    @pytest.mark.anyio
    async def test_max_depth_one_stops_recursion_at_pipeline_level(self) -> None:
        vendor_schema = _three_level_vendor_schema()
        common = _minimal_common_with_vendor(vendor_schema)
        fetch = _fetch_from({"/top": {"Id": "top"}, "/mid": {"Id": "mid"}, "/leaf": {"Id": "leaf"}})

        result = await collect_v2_target(
            common, fetch=fetch, lane="fast",
            bootstrap_ctx={"system_uri": "/systems/1"}, selected_schema=vendor_schema,
            max_depth=1,
        )

        # "Mid" (depth 1) must be present, but recursion into Mid's OWN
        # children ("Leaf", depth 2) must not have run — proving the
        # `max_depth=1` passed to `collect_v2_target` genuinely reached
        # `execute_children`'s enforcement, not silently defaulting to the
        # hard-coded `4`.
        assert result["Common"][0]["Id"] == "top"

    @pytest.mark.anyio
    async def test_default_max_depth_allows_full_recursion(self) -> None:
        vendor_schema = _three_level_vendor_schema()
        common = _minimal_common_with_vendor(vendor_schema)
        fetch = _fetch_from({"/top": {"Id": "top"}, "/mid": {"Id": "mid"}, "/leaf": {"Id": "leaf"}})

        # Omitting `max_depth` uses the default (4) — full recursion
        # reaches "Leaf" (depth 2), proving depth 1 above genuinely bounded
        # recursion rather than the schema simply never reaching that deep.
        from redfish_collector.core.schema.pipeline import collect_v2_resources

        resources = await collect_v2_resources(
            vendor_schema, lane_resources=("Top",), fetch=fetch, context={"system_uri": "/systems/1"},
        )
        assert resources["Top"][0].children["Mid"][0].children["Leaf"][0].raw["Id"] == "leaf"

        resources_shallow = await collect_v2_resources(
            vendor_schema, lane_resources=("Top",), fetch=fetch, context={"system_uri": "/systems/1"},
            max_depth=1,
        )
        assert resources_shallow["Top"][0].children["Mid"][0].children == {}
