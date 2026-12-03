"""T013: fixed v2 transform vocabulary + final Type validation tests."""

from __future__ import annotations

import math

import pytest

from redfish_collector.core.schema.models import TransformDef
from redfish_collector.core.schema.transforms import TransformError, apply_transform, apply_transforms, validate_type


class TestToNumber:
    def test_accepts_finite_number(self) -> None:
        assert apply_transform(42, TransformDef(op="to-number")) == 42.0

    def test_accepts_strict_decimal_string(self) -> None:
        assert apply_transform("12.5", TransformDef(op="to-number")) == 12.5

    def test_rejects_boolean(self) -> None:
        with pytest.raises(TransformError):
            apply_transform(True, TransformDef(op="to-number"))

    def test_rejects_nan(self) -> None:
        with pytest.raises(TransformError):
            apply_transform(math.nan, TransformDef(op="to-number"))

    def test_rejects_infinity(self) -> None:
        with pytest.raises(TransformError):
            apply_transform(math.inf, TransformDef(op="to-number"))

    def test_rejects_non_numeric_string(self) -> None:
        with pytest.raises(TransformError):
            apply_transform("not-a-number", TransformDef(op="to-number"))


class TestArithmetic:
    def test_multiply(self) -> None:
        assert apply_transform(10, TransformDef(op="multiply", value=2)) == 20

    def test_divide(self) -> None:
        assert apply_transform(10, TransformDef(op="divide", value=4)) == 2.5

    def test_add(self) -> None:
        assert apply_transform(10, TransformDef(op="add", value=5)) == 15

    def test_round(self) -> None:
        assert apply_transform(3.14159, TransformDef(op="round", digits=2)) == 3.14

    def test_arithmetic_rejects_non_numeric_input(self) -> None:
        with pytest.raises(TransformError):
            apply_transform("nope", TransformDef(op="multiply", value=2))


class TestMap:
    def test_exact_key_lookup(self) -> None:
        assert apply_transform("ENABLED", TransformDef(op="map", values={"ENABLED": 0, "DISABLED": 2})) == 0

    def test_missing_key_without_default_fails(self) -> None:
        with pytest.raises(TransformError):
            apply_transform("UNKNOWN", TransformDef(op="map", values={"ENABLED": 0}))

    def test_missing_key_with_default_uses_default(self) -> None:
        assert apply_transform("UNKNOWN", TransformDef(op="map", values={"ENABLED": 0}, default=99)) == 99


class TestChainedTransforms:
    def test_ordered_pipeline(self) -> None:
        transforms = (
            TransformDef(op="to-number"),
            TransformDef(op="multiply", value=2),
            TransformDef(op="round", digits=1),
        )
        assert apply_transforms("3.14159", transforms) == 6.3


class TestStatusNormalization:
    def test_dict_with_both_keys_passthrough(self) -> None:
        assert validate_type({"State": "Enabled", "Health": "OK"}, "status") == {"State": "Enabled", "Health": "OK"}

    def test_dict_missing_health_defaults_unknown(self) -> None:
        assert validate_type({"State": "Enabled"}, "status") == {"State": "Enabled", "Health": "Unknown"}

    def test_bare_string_becomes_state(self) -> None:
        assert validate_type("Enabled", "status") == {"State": "Enabled", "Health": "Unknown"}

    def test_none_becomes_both_unknown(self) -> None:
        assert validate_type(None, "status") == {"State": "Unknown", "Health": "Unknown"}


class TestFinalTypeValidation:
    def test_string_type_rejects_non_string(self) -> None:
        with pytest.raises(TransformError):
            validate_type(42, "string")

    def test_string_type_rejects_bool(self) -> None:
        with pytest.raises(TransformError):
            validate_type(True, "string")

    def test_number_type_accepts_float(self) -> None:
        assert validate_type(3.5, "number") == 3.5

    def test_boolean_type_accepts_bool(self) -> None:
        assert validate_type(False, "boolean") is False

    def test_object_type_accepts_dict(self) -> None:
        assert validate_type({"a": 1}, "object") == {"a": 1}

    def test_object_type_rejects_scalar(self) -> None:
        with pytest.raises(TransformError):
            validate_type("scalar", "object")
