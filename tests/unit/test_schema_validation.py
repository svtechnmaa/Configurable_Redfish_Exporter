"""T008: schema versioning/validation tests (contracts/schema-format-contract.md)."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
import yaml

from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.models import CommonSchemaV2, LegacySchema, VendorModelSchemaV2
from redfish_collector.core.schema.validation import SchemaValidationError

VALID_COMMON: dict[str, Any] = {
    "Version": 2,
    "Kind": "CommonSchema",
    "Bootstrap": {
        "ServiceRoot": {"Capture": {"service_root": "$.Id", "systems_collection": '$.Systems."@odata.id"'}},
        "System": {"Capture": {"system_id": "$.Id", "manufacturer": "$.Manufacturer", "model": "$.Model"}},
    },
    "ModelSchemas": [
        {
            "Id": "test-rule",
            "Priority": 100,
            "ManufacturerRegex": "TestVendor",
            "ModelRegex": "TestModel",
            "Schema": "TestVendorModel.yml",
        }
    ],
}

VALID_VENDOR_MODEL: dict[str, Any] = {
    "Version": 2,
    "Kind": "VendorModelSchema",
    "Model": "Test Model",
    "Collection": {"Fast": {"Resources": ["Common"]}, "Slow": {"Resources": ["Storage"]}},
    "Resources": {
        "Common": {
            "Strategies": [{"Id": "main", "Kind": "object", "URI": "/redfish/v1/Systems/{{ system_id }}"}]
        },
        "Storage": {
            "Strategies": [
                {
                    "Id": "main",
                    "Kind": "collection",
                    "URI": "/redfish/v1/Systems/{{ system_id }}/Storage",
                    "Members": '$.Members[*]."@odata.id"',
                }
            ]
        },
    },
    "Components": {
        "Common": {
            "Records": {"Resource": "Common", "Select": "object"},
            "Identity": {"Select": [{"Path": "$.Id"}]},
            "Fields": {"Name": {"Type": "string", "Select": [{"Path": "$.Name"}]}},
        }
    },
}


def _write(tmp_path: Path, name: str, data: dict[str, Any]) -> Path:
    p = tmp_path / name
    p.write_text(yaml.safe_dump(data), encoding="utf-8")
    return p


def _write_pair(tmp_path: Path, common_overrides=None, vendor_overrides=None) -> Path:
    common = copy.deepcopy(VALID_COMMON)
    if common_overrides:
        common.update(common_overrides)
    vendor = copy.deepcopy(VALID_VENDOR_MODEL)
    if vendor_overrides:
        vendor.update(vendor_overrides)
    common_path = _write(tmp_path, "Common.yml", common)
    _write(tmp_path, "TestVendorModel.yml", vendor)
    return common_path


class TestDiscriminator:
    def test_v1_legacy_no_version_key(self, tmp_path: Path) -> None:
        path = _write(tmp_path, "Legacy.yml", {"Metadata": {"RedfishV1": {"$inituri": "/redfish/v1/Systems"}}})
        result = load_schema_file(path)
        assert isinstance(result, LegacySchema)
        assert result.raw["Metadata"]["RedfishV1"]["$inituri"] == "/redfish/v1/Systems"

    def test_v2_common_schema_loads(self, tmp_path: Path) -> None:
        path = _write_pair(tmp_path)
        result = load_schema_file(path)
        assert isinstance(result, CommonSchemaV2)
        assert isinstance(result.model_schemas[0].schema, VendorModelSchemaV2)

    def test_unsupported_version_rejected(self, tmp_path: Path) -> None:
        path = _write(tmp_path, "Bad.yml", {**VALID_COMMON, "Version": 99})
        with pytest.raises(SchemaValidationError, match="Version"):
            load_schema_file(path)

    def test_kind_mismatch_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Kind"] = "CommonSchema"
        path = _write(tmp_path, "Bad.yml", bad)
        # Declaring the wrong Kind makes this file get parsed under the WRONG
        # structural rules, so it fails as "unknown keys" for that Kind —
        # itself proof that Kind genuinely gates which key set is accepted.
        with pytest.raises(SchemaValidationError, match="unknown key"):
            load_schema_file(path)


class TestUnknownAndRequiredKeys:
    def test_unknown_top_level_key_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["NotARealKey"] = 1
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="NotARealKey"):
            load_schema_file(path)

    def test_missing_bootstrap_system_capture_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        del bad["Bootstrap"]["System"]["Capture"]["manufacturer"]
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="manufacturer"):
            load_schema_file(path)

    def test_reserved_system_uri_capture_name_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["System"]["Capture"]["system_uri"] = "$.Foo"
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="system_uri"):
            load_schema_file(path)

    def test_unknown_nested_key_in_resource_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Resources"]["Common"]["NotAKey"] = 1
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="NotAKey"):
            load_schema_file(path)


class TestDuplicateFieldNames:
    def test_duplicate_model_schemas_id_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["ModelSchemas"].append(dict(bad["ModelSchemas"][0]))
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="duplicate ModelSchemas Id"):
            load_schema_file(path)

    def test_duplicate_strategy_id_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Resources"]["Common"]["Strategies"].append(dict(bad["Resources"]["Common"]["Strategies"][0]))
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="duplicate strategy Id"):
            load_schema_file(path)


class TestEmptySlowResourcesAcceptedAtLoad:
    """`research.md` Group 3 (item 1): `Collection.Slow.Resources: []` must
    be a VALID, explicit way to declare a model has no Slow-lane work at
    all — previously rejected outright at schema load time with
    `SchemaValidationError`, which made the runtime consumer logic
    (`target_state.py`'s `slow_disabled`, `cycle_callbacks.py`'s empty-Slow
    check) permanently unreachable regardless of its own correctness. The
    `Slow` block and its `Resources` key must still both be explicitly
    present — an entirely omitted `Slow` block remains a load-time error,
    since a schema author must state that omission was intentional."""

    def test_explicit_empty_slow_resources_accepted(self, tmp_path: Path) -> None:
        vendor = copy.deepcopy(VALID_VENDOR_MODEL)
        vendor["Collection"]["Slow"] = {"Resources": []}
        common_path = _write(tmp_path, "Common.yml", VALID_COMMON)
        _write(tmp_path, "TestVendorModel.yml", vendor)
        result = load_schema_file(common_path)
        vendor_schema = result.model_schemas[0].schema
        assert vendor_schema.slow_resources == ()
        assert vendor_schema.fast_resources == ("Common",)

    def test_missing_slow_block_entirely_still_rejected(self, tmp_path: Path) -> None:
        vendor = copy.deepcopy(VALID_VENDOR_MODEL)
        del vendor["Collection"]["Slow"]
        path = _write(tmp_path, "Bad.yml", vendor)
        with pytest.raises(SchemaValidationError, match="Collection.Slow"):
            load_schema_file(path)

    def test_slow_block_present_but_missing_resources_key_still_rejected(self, tmp_path: Path) -> None:
        vendor = copy.deepcopy(VALID_VENDOR_MODEL)
        vendor["Collection"]["Slow"] = {}
        path = _write(tmp_path, "Bad.yml", vendor)
        with pytest.raises(SchemaValidationError, match="Collection.Slow.Resources"):
            load_schema_file(path)


class TestBootstrapAuthenticationFallbackURIValidatedAtLoad:
    """`research.md` Group 2 (item 4): `Bootstrap.Authentication.FallbackURI`
    must be a rooted same-target path, rejected at schema LOAD time — not
    merely relied on at runtime, where `same_target.validate_same_target_url`
    still separately re-validates the constructed initial URL and every
    redirect once the actual target host is known."""

    def test_default_value_loads_successfully(self, tmp_path: Path) -> None:
        path = _write_pair(tmp_path)
        result = load_schema_file(path)
        assert result.bootstrap.session_fallback_uri == "/redfish/v1/SessionService/Sessions"

    def test_custom_rooted_path_accepted(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["Authentication"] = {"FallbackURI": "/redfish/v1/SessionService/CustomSessions"}
        path = _write_pair(tmp_path, common_overrides=bad)
        result = load_schema_file(path)
        assert result.bootstrap.session_fallback_uri == "/redfish/v1/SessionService/CustomSessions"

    def test_absolute_url_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["Authentication"] = {"FallbackURI": "https://attacker.example/evil"}
        path = _write_pair(tmp_path, common_overrides=bad)
        with pytest.raises(SchemaValidationError, match="FallbackURI"):
            load_schema_file(path)

    def test_scheme_relative_url_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["Authentication"] = {"FallbackURI": "//attacker.example/evil"}
        path = _write_pair(tmp_path, common_overrides=bad)
        with pytest.raises(SchemaValidationError, match="FallbackURI"):
            load_schema_file(path)

    def test_non_rooted_relative_path_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["Authentication"] = {"FallbackURI": "redfish/v1/SessionService/Sessions"}
        path = _write_pair(tmp_path, common_overrides=bad)
        with pytest.raises(SchemaValidationError, match="FallbackURI"):
            load_schema_file(path)

    def test_empty_string_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Bootstrap"]["Authentication"] = {"FallbackURI": ""}
        path = _write_pair(tmp_path, common_overrides=bad)
        with pytest.raises(SchemaValidationError, match="FallbackURI"):
            load_schema_file(path)


class TestRegexAndJSONPathCompilation:
    def test_bad_manufacturer_regex_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["ModelSchemas"][0]["ManufacturerRegex"] = "("
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="regex does not compile"):
            load_schema_file(path)

    def test_bad_jsonpath_in_field_select_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Components"]["Common"]["Fields"]["Name"]["Select"][0]["Path"] = "$.[[["
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="JSONPath does not compile"):
            load_schema_file(path)

    def test_repeated_compile_of_same_expression_returns_cached_object(self) -> None:
        """Reproduces the production defect: `jsonpath_ng.ext.parse` rebuilds
        its PLY lexer/parser from scratch on every call. `loader.py` alone
        issues ~18 compile calls per schema file at import time, and
        `executor.py` re-issues the same finite set of expressions on every
        single request (hundreds per scrape) — both must reuse one compiled
        object per expression string, not recompile it every time."""
        from redfish_collector.core.schema.validation import compile_jsonpath

        first = compile_jsonpath("$.Foo.Bar[*].Baz", context="test")
        second = compile_jsonpath("$.Foo.Bar[*].Baz", context="test")
        assert first is second

    def test_bounded_repeated_compile_cost_for_finite_expression_set(self) -> None:
        """A bounded regression guard for the startup/hot-path cost this
        caching eliminates: 2,000 repeated compiles of a small, finite set
        of expressions (representative of one schema file's validation
        calls, or one scrape's field-extraction calls) must complete well
        under the multi-second cost uncached PLY reconstruction would incur
        (the "jsonpath parse cost dominates" issue — ~20ms+ per call
        uncached, i.e. 2,000 calls would take 40+ seconds; cached, it is
        near-instant)."""
        import time

        from redfish_collector.core.schema.validation import compile_jsonpath

        expressions = [f"$.Component{i}.Field[*].Value" for i in range(20)]
        # One warmup pass pays jsonpath_ng's one-time PLY lexer/parser-table
        # cold start (a fixed, unavoidable per-process cost unrelated to
        # this cache) and populates the cache for every expression here.
        for expr in expressions:
            compile_jsonpath(expr, context="test")

        started = time.monotonic()
        for _ in range(2000):
            for expr in expressions:
                compile_jsonpath(expr, context="test")
        elapsed = time.monotonic() - started
        assert elapsed < 2.0, f"40,000 cache-hit compiles took {elapsed:.2f}s — caching regressed"


class TestEmptyReferencedSchema:
    def test_empty_referenced_schema_marks_rule_unavailable_not_load_failure(self, tmp_path: Path) -> None:
        common_path = _write(tmp_path, "Common.yml", VALID_COMMON)
        (tmp_path / "TestVendorModel.yml").write_text("", encoding="utf-8")
        result = load_schema_file(common_path)
        assert isinstance(result, CommonSchemaV2)
        rule = result.model_schemas[0]
        assert rule.schema is None
        assert rule.unavailable_reason is not None
        assert "missing or empty" in rule.unavailable_reason

    def test_missing_referenced_schema_marks_rule_unavailable(self, tmp_path: Path) -> None:
        common = copy.deepcopy(VALID_COMMON)
        common["ModelSchemas"][0]["Schema"] = "DoesNotExist.yml"
        common_path = _write(tmp_path, "Common.yml", common)
        result = load_schema_file(common_path)
        rule = result.model_schemas[0]
        assert rule.schema is None
        assert "missing or empty" in rule.unavailable_reason


class TestReferencedSchemaContainment:
    """Production-loader containment tests (not helper-only): a malformed or
    traversal-shaped `ModelSchemas[].Schema` entry must be caught at the real
    `_load_common_v2` referenced-model open, before any stat/open — enforced
    via `core/security/containment.resolve_schema_path`, the same containment
    module already used for the `config` query parameter. A bad rule must be
    marked unavailable WITHOUT disabling an unrelated, valid second rule."""

    def _two_rule_common(self, bad_schema_ref: str) -> dict[str, Any]:
        common = copy.deepcopy(VALID_COMMON)
        common["ModelSchemas"][0]["Schema"] = bad_schema_ref
        common["ModelSchemas"].append({
            "Id": "good-rule",
            "Priority": 50,
            "ManufacturerRegex": "GoodVendor",
            "ModelRegex": "GoodModel",
            "Schema": "GoodVendorModel.yml",
        })
        return common

    def _assert_bad_rule_unavailable_good_rule_usable(self, tmp_path: Path, bad_schema_ref: str) -> None:
        common = self._two_rule_common(bad_schema_ref)
        common_path = _write(tmp_path, "Common.yml", common)
        _write(tmp_path, "GoodVendorModel.yml", VALID_VENDOR_MODEL)
        result = load_schema_file(common_path)
        bad_rule = next(r for r in result.model_schemas if r.id == "test-rule")
        good_rule = next(r for r in result.model_schemas if r.id == "good-rule")
        assert bad_rule.schema is None
        assert bad_rule.unavailable_reason is not None
        assert "containment" in bad_rule.unavailable_reason
        assert good_rule.schema is not None
        assert good_rule.unavailable_reason is None

    def test_path_traversal_rejected(self, tmp_path: Path) -> None:
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "../../../../etc/passwd")

    def test_path_separator_rejected(self, tmp_path: Path) -> None:
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "subdir/Model.yml")

    def test_double_suffix_rejected(self, tmp_path: Path) -> None:
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "Model.yml.yml")

    def test_invalid_extension_rejected(self, tmp_path: Path) -> None:
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "Model.yaml")

    def test_absolute_path_rejected(self, tmp_path: Path) -> None:
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "/etc/passwd")

    def test_symlink_escape_rejected(self, tmp_path: Path) -> None:
        outside = tmp_path.parent / "outside_schemas_root.yml"
        outside.write_text("Version: 2\nKind: VendorModelSchema\n", encoding="utf-8")
        link = tmp_path / "Escape.yml"
        try:
            link.symlink_to(outside)
        except OSError:
            pytest.skip("symlinks not supported in this environment")
        self._assert_bad_rule_unavailable_good_rule_usable(tmp_path, "Escape.yml")


class TestResourceKindValidation:
    def test_collection_kind_without_members_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        del bad["Resources"]["Storage"]["Strategies"][0]["Members"]
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="Members is required"):
            load_schema_file(path)

    def test_object_kind_with_members_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Resources"]["Common"]["Strategies"][0]["Members"] = "$.Foo"
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="Members is forbidden"):
            load_schema_file(path)

    def test_unknown_strategy_kind_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Resources"]["Common"]["Strategies"][0]["Kind"] = "not-a-real-kind"
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="Kind must be one of"):
            load_schema_file(path)

    def test_fast_slow_resource_overlap_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Collection"]["Slow"]["Resources"].append("Common")
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="both Fast and Slow"):
            load_schema_file(path)

    def test_component_resource_reference_must_exist(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Components"]["Common"]["Records"]["Resource"] = "DoesNotExist"
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="undeclared resource"):
            load_schema_file(path)


class TestCommonVendorSeparation:
    def test_common_schema_with_vendor_only_keys_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_COMMON)
        bad["Resources"] = VALID_VENDOR_MODEL["Resources"]
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="Resources"):
            load_schema_file(path)

    def test_vendor_schema_with_common_only_keys_rejected(self, tmp_path: Path) -> None:
        bad = copy.deepcopy(VALID_VENDOR_MODEL)
        bad["Bootstrap"] = VALID_COMMON["Bootstrap"]
        path = _write(tmp_path, "Bad.yml", bad)
        with pytest.raises(SchemaValidationError, match="Bootstrap"):
            load_schema_file(path)
