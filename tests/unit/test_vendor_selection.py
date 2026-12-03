"""T011: deterministic vendor-model selection tests (research.md §8, SC-014)."""

from __future__ import annotations

from redfish_collector.core.schema.models import CommonSchemaV2, ModelSchemaRule, VendorModelSchemaV2
from redfish_collector.core.schema.selection import (
    SchemaSelectionError,
    select_v1_model_schema,
    select_v2_model_schema,
)
import pytest


def _common(rules: tuple[ModelSchemaRule, ...]) -> CommonSchemaV2:
    return CommonSchemaV2(path="Common.yml", safety=None, bootstrap=None, model_schemas=rules)  # type: ignore[arg-type]


def _rule(id_: str, priority: int, mreg: str, moreg: str, *, required=(), schema="ok", unavailable=None) -> ModelSchemaRule:
    return ModelSchemaRule(
        id=id_,
        priority=priority,
        manufacturer_regex=mreg,
        model_regex=moreg,
        schema_file=f"{id_}.yml",
        required_capabilities=required,
        schema=schema,
        unavailable_reason=unavailable,
    )


class TestV2HighestPrioritySelection:
    def test_highest_priority_wins(self) -> None:
        common = _common((_rule("low", 10, "HPE", "Gen11"), _rule("high", 100, "HPE", "Gen11")))
        result = select_v2_model_schema(common, manufacturer="HPE", model="ProLiant Gen11", capabilities={})
        assert result.rule.id == "high"

    def test_no_match_fails_cleanly(self) -> None:
        common = _common((_rule("only", 10, "HPE", "Gen11"),))
        with pytest.raises(SchemaSelectionError, match="no ModelSchemas rule matches"):
            select_v2_model_schema(common, manufacturer="Dell", model="R650", capabilities={})

    def test_same_priority_tie_rejected(self) -> None:
        common = _common((_rule("a", 50, "HPE", "Gen11"), _rule("b", 50, "HPE", "Gen11")))
        with pytest.raises(SchemaSelectionError, match="ambiguous ModelSchemas selection"):
            select_v2_model_schema(common, manufacturer="HPE", model="ProLiant Gen11", capabilities={})

    def test_lower_priority_does_not_tie_with_higher(self) -> None:
        common = _common((_rule("a", 50, "HPE", "Gen11"), _rule("b", 50, "HPE", "Gen11"), _rule("c", 90, "HPE", "Gen11")))
        result = select_v2_model_schema(common, manufacturer="HPE", model="ProLiant Gen11", capabilities={})
        assert result.rule.id == "c"


class TestRequiredCapabilities:
    def test_rule_skipped_when_required_capability_absent(self) -> None:
        common = _common(
            (
                _rule("needs-telemetry", 100, "HPE", "Gen11", required=("telemetry_service",)),
                _rule("fallback", 10, "HPE", "Gen11"),
            )
        )
        result = select_v2_model_schema(
            common, manufacturer="HPE", model="ProLiant Gen11", capabilities={"telemetry_service": None}
        )
        assert result.rule.id == "fallback"

    def test_rule_selected_when_required_capability_present(self) -> None:
        common = _common(
            (
                _rule("needs-telemetry", 100, "HPE", "Gen11", required=("telemetry_service",)),
                _rule("fallback", 10, "HPE", "Gen11"),
            )
        )
        result = select_v2_model_schema(
            common, manufacturer="HPE", model="ProLiant Gen11", capabilities={"telemetry_service": "/redfish/v1/TelemetryService"}
        )
        assert result.rule.id == "needs-telemetry"


class TestUnavailableHighestRule:
    def test_unavailable_highest_priority_rule_fails_cleanly_no_fallthrough(self) -> None:
        common = _common(
            (
                _rule("broken", 100, "HPE", "Gen11", schema=None, unavailable="referenced schema file missing"),
                _rule("would-work", 10, "HPE", "Gen11"),
            )
        )
        with pytest.raises(SchemaSelectionError, match="is unavailable"):
            select_v2_model_schema(common, manufacturer="HPE", model="ProLiant Gen11", capabilities={})


class TestV1DeclarationOrder:
    def test_first_declared_match_wins(self) -> None:
        model_schema = {
            "Dell": {"R750": "DellPowerEdgeR750.yml", "R650": "DellPowerEdgeR650.yml"},
        }
        # "PowerEdge R650" contains neither "R750" nor matches before "R650" is tried
        result = select_v1_model_schema(model_schema, manufacturer="Dell Inc.", model="PowerEdge R650")
        assert result == "DellPowerEdgeR650.yml"

    def test_vendor_declaration_order_first_match_wins(self) -> None:
        # Two vendor keys that could both substring-match; first declared wins.
        model_schema = {"HP": {"Gen11": "HPGen11.yml"}, "HPE": {"Gen11": "HPEGen11.yml"}}
        result = select_v1_model_schema(model_schema, manufacturer="HPE", model="ProLiant Gen11")
        assert result == "HPGen11.yml"  # "HP" is declared first and "HP" in "HPE" is True

    def test_no_match_returns_none(self) -> None:
        model_schema = {"Dell": {"R650": "DellPowerEdgeR650.yml"}}
        assert select_v1_model_schema(model_schema, manufacturer="HPE", model="Gen11") is None
