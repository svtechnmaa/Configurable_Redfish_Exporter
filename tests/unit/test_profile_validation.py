"""T006: deployment profile contract tests (contracts/deployment-profile-contract.md)."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
import yaml

from redfish_collector.core.config.profile import (
    DeploymentProfile,
    ProfileValidationError,
    load_profile,
    validate_profiles_directory,
)

MINIMAL_VALID: dict[str, Any] = {
    "Auth": {"Username": "readonly", "Password": "fixture-not-a-real-secret"},
    "Metrics": [
        {
            "Name": "PhysicalServer_State",
            "Description": "physical server state status",
            "Type": "Gauge",
            "Label": ["ServerAddress"],
            "Datapoint": "Common",
            "Result": "State",
            "StatusCode": {"ENABLED": 0},
        }
    ],
}


def _write(tmp_path: Path, name: str, data: dict[str, Any]) -> Path:
    path = tmp_path / f"{name}.yml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def test_minimal_profile_loads_with_every_default(tmp_path: Path) -> None:
    path = _write(tmp_path, "sample", MINIMAL_VALID)
    profile = load_profile(path)
    assert isinstance(profile, DeploymentProfile)
    assert profile.auth.username == "readonly"
    assert profile.tuning.max_parallel_targets == 50
    assert profile.tuning.target_concurrency == 8
    assert profile.tuning.fast.ttl_seconds == 30
    assert profile.tuning.fast.deadline_seconds == 15
    assert profile.tuning.slow.refresh_interval_seconds == 600
    assert profile.tuning.slow.ttl_seconds == 900
    assert profile.tuning.slow.deadline_seconds == 90
    assert profile.tuning.cycle.max_duration_seconds == 180
    assert profile.tuning.cache.response_ttl_seconds == 180
    assert profile.tuning.cache.max_targets == 500
    assert profile.tuning.overload.retry_after_seconds == 5
    assert profile.tuning.refresh.max_concurrent_refreshes == 16
    assert profile.tuning.refresh.max_concurrent_cycles_per_bmc == 8
    assert profile.tuning.crawl.batch_size == 8
    assert profile.tuning.crawl.max_queued_requests_per_lane == 64
    assert profile.tuning.crawl.fast_batch_limit == 4
    assert profile.tuning.max_response_bytes == 10485760
    assert profile.tuning.io.max_in_flight_response_bytes == 67108864
    assert profile.tuning.login.timeout_seconds == 60
    assert profile.tuning.login.max_attempts == 3
    assert profile.tuning.request.timeout_seconds == 30
    assert profile.tuning.request.max_attempts == 5
    assert profile.tuning.request.backoff_base_seconds == 0.5
    assert profile.tuning.request.backoff_cap_seconds == 30
    assert profile.tuning.logout.timeout_seconds == 60
    assert profile.tuning.shutdown.grace_seconds == 30
    assert profile.tuning.debug.root_directory == "/tmp/redfish-data"
    assert profile.tuning.debug.write_raw_data is False
    assert profile.tuning.debug.write_normalized_data is False
    assert profile.tuning.telemetry.max_future_skew_seconds == 300
    assert profile.tuning.telemetry.max_age_seconds == 3600
    assert profile.tuning.telemetry.max_values_read_per_report == 50000
    assert profile.metrics == MINIMAL_VALID["Metrics"]


def test_missing_auth_fails_load(tmp_path: Path) -> None:
    data = copy.deepcopy(MINIMAL_VALID)
    del data["Auth"]
    path = _write(tmp_path, "no_auth", data)
    with pytest.raises(ProfileValidationError, match="Auth"):
        load_profile(path)


def test_split_auth_metrics_across_files_is_rejected(tmp_path: Path) -> None:
    """FR-005: Auth and Metrics must live in ONE file — simulate a maintainer
    trying to reference an external metrics file instead of inlining it."""
    data = copy.deepcopy(MINIMAL_VALID)
    data["MetricsFile"] = "other.yml"  # unknown top-level key -> reject
    path = _write(tmp_path, "split", data)
    with pytest.raises(ProfileValidationError, match="MetricsFile"):
        load_profile(path)


def test_nonexistent_profile_file_fails_cleanly_not_a_crash(tmp_path: Path) -> None:
    with pytest.raises(ProfileValidationError, match="does not exist"):
        load_profile(tmp_path / "does-not-exist.yml")


def test_missing_metrics_fails_load(tmp_path: Path) -> None:
    data = copy.deepcopy(MINIMAL_VALID)
    del data["Metrics"]
    path = _write(tmp_path, "no_metrics", data)
    with pytest.raises(ProfileValidationError, match="Metrics"):
        load_profile(path)


@pytest.mark.parametrize(
    "override,expected_match",
    [
        ({"MaxParallelTargets": 0}, "MaxParallelTargets"),
        ({"MaxParallelTargets": 10001}, "MaxParallelTargets"),
        ({"TargetConcurrency": 65}, "TargetConcurrency"),
        ({"Cache": {"ResponseTTLSeconds": 0}}, "ResponseTTLSeconds"),
        ({"Overload": {"RetryAfterSeconds": 61}}, "RetryAfterSeconds"),
        ({"Request": {"BackoffBaseSeconds": 0.05}}, "BackoffBaseSeconds"),
    ],
)
def test_out_of_range_tuning_value_fails_load(
    tmp_path: Path, override: dict[str, Any], expected_match: str
) -> None:
    data = copy.deepcopy(MINIMAL_VALID)
    data["Tuning"] = override
    path = _write(tmp_path, "bad_range", data)
    with pytest.raises(ProfileValidationError, match=expected_match):
        load_profile(path)


def test_unknown_tuning_key_fails_load(tmp_path: Path) -> None:
    data = copy.deepcopy(MINIMAL_VALID)
    data["Tuning"] = {"TotallyMadeUpKey": 1}
    path = _write(tmp_path, "unknown_key", data)
    with pytest.raises(ProfileValidationError, match="TotallyMadeUpKey"):
        load_profile(path)


class TestIntegerOnlyTuningRejectsFloats:
    """Regression: a fractional float previously passed range validation
    for an integer-only setting (numeric and in-range is not the same as
    matching the field's declared type) and was stored as-is, only to crash
    `range()`/slice arithmetic downstream (e.g. `batching.bounded_gather`)
    during request processing rather than failing at startup."""

    @pytest.mark.parametrize(
        "override,expected_match",
        [
            ({"MaxParallelTargets": 50.5}, "MaxParallelTargets"),
            ({"TargetConcurrency": 8.5}, "TargetConcurrency"),
            ({"Crawl": {"BatchSize": 8.5}}, "Crawl.BatchSize"),
            ({"Cache": {"MaxTargets": 500.5}}, "Cache.MaxTargets"),
        ],
    )
    def test_fractional_float_rejected_for_integer_field(
        self, tmp_path: Path, override: dict[str, Any], expected_match: str
    ) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = override
        path = _write(tmp_path, "fractional_float", data)
        with pytest.raises(ProfileValidationError, match=expected_match):
            load_profile(path)

    def test_whole_number_float_is_coerced_to_a_real_int(self, tmp_path: Path) -> None:
        """A whole-number float (e.g. from `BatchSize: 8.0`) must still be
        rejected as raw-float storage would be — `range(0, n, 8.0)` fails
        exactly like `range(0, n, 8.5)` does, regardless of the fractional
        part — so it is coerced to an actual `int` rather than merely
        accepted as a float that happens to equal a whole number."""
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Crawl": {"BatchSize": 8.0}}
        path = _write(tmp_path, "whole_float", data)
        profile = load_profile(path)
        assert profile.tuning.crawl.batch_size == 8
        assert isinstance(profile.tuning.crawl.batch_size, int)
        assert not isinstance(profile.tuning.crawl.batch_size, bool)

    def test_boolean_still_rejected_for_integer_field(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"MaxParallelTargets": True}
        path = _write(tmp_path, "bool_value", data)
        with pytest.raises(ProfileValidationError, match="MaxParallelTargets"):
            load_profile(path)

    def test_float_only_fields_still_accept_fractional_values(self, tmp_path: Path) -> None:
        """Fields intentionally modeled as floating-point (request timeout
        and backoff durations) must keep accepting genuine fractional
        values — this fix must not over-tighten those."""
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {
            "Request": {
                "TimeoutSeconds": 12.5,
                "BackoffBaseSeconds": 0.75,
                "BackoffCapSeconds": 45.25,
            }
        }
        path = _write(tmp_path, "float_fields", data)
        profile = load_profile(path)
        assert profile.tuning.request.timeout_seconds == 12.5
        assert profile.tuning.request.backoff_base_seconds == 0.75
        assert profile.tuning.request.backoff_cap_seconds == 45.25

    def test_float_only_fields_accept_plain_int_input_too(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Request": {"TimeoutSeconds": 45}}
        path = _write(tmp_path, "int_into_float_field", data)
        profile = load_profile(path)
        assert profile.tuning.request.timeout_seconds == 45.0
        assert isinstance(profile.tuning.request.timeout_seconds, float)


class TestDebugFieldTypeValidation:
    """Regression: `Tuning.Debug.WriteRawData`/`WriteNormalizedData` and
    `RootDirectory` previously had no type check at all (their `bounds` is
    `None`, so `_validate_numeric` returned them unchanged). A quoted YAML
    string like `WriteRawData: "false"` is truthy in Python, so it would
    silently enable `DebugArtifactStore` persistence despite the operator's
    intent to disable it. These must now be rejected at profile-load time."""

    @pytest.mark.parametrize(
        "override,expected_match",
        [
            ({"Debug": {"WriteRawData": "false"}}, "Debug.WriteRawData"),
            ({"Debug": {"WriteRawData": "true"}}, "Debug.WriteRawData"),
            ({"Debug": {"WriteRawData": 0}}, "Debug.WriteRawData"),
            ({"Debug": {"WriteRawData": 1}}, "Debug.WriteRawData"),
            ({"Debug": {"WriteNormalizedData": "no"}}, "Debug.WriteNormalizedData"),
            ({"Debug": {"WriteNormalizedData": ""}}, "Debug.WriteNormalizedData"),
        ],
    )
    def test_nonboolean_write_flag_rejected(
        self, tmp_path: Path, override: dict[str, Any], expected_match: str
    ) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = override
        path = _write(tmp_path, "bad_debug_flag", data)
        with pytest.raises(ProfileValidationError, match=expected_match):
            load_profile(path)

    def test_actual_boolean_write_flags_still_accepted(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Debug": {"WriteRawData": True, "WriteNormalizedData": False}}
        path = _write(tmp_path, "good_debug_flags", data)
        profile = load_profile(path)
        assert profile.tuning.debug.write_raw_data is True
        assert profile.tuning.debug.write_normalized_data is False

    def test_nonstring_root_directory_rejected(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Debug": {"RootDirectory": 12345}}
        path = _write(tmp_path, "bad_root_directory_type", data)
        with pytest.raises(ProfileValidationError, match="Debug.RootDirectory"):
            load_profile(path)

    def test_relative_root_directory_rejected(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Debug": {"RootDirectory": "relative/path"}}
        path = _write(tmp_path, "bad_root_directory_relative", data)
        with pytest.raises(ProfileValidationError, match="RootDirectory must be an absolute path"):
            load_profile(path)

    def test_absolute_root_directory_accepted(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Debug": {"RootDirectory": "/var/lib/redfish-debug"}}
        path = _write(tmp_path, "good_root_directory", data)
        profile = load_profile(path)
        assert profile.tuning.debug.root_directory == "/var/lib/redfish-debug"


class TestCrossFieldValidation:
    def test_fast_deadline_exceeding_cycle_duration_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Cycle": {"MaxDurationSeconds": 10}, "Fast": {"DeadlineSeconds": 15}}
        path = _write(tmp_path, "bad_fast_deadline", data)
        with pytest.raises(ProfileValidationError, match="Fast.DeadlineSeconds"):
            load_profile(path)

    def test_slow_deadline_exceeding_cycle_duration_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Cycle": {"MaxDurationSeconds": 20}, "Slow": {"DeadlineSeconds": 90}}
        path = _write(tmp_path, "bad_slow_deadline", data)
        with pytest.raises(ProfileValidationError, match="Slow.DeadlineSeconds"):
            load_profile(path)

    def test_batch_size_exceeding_target_concurrency_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"TargetConcurrency": 2, "Crawl": {"BatchSize": 8}}
        path = _write(tmp_path, "bad_batch_concurrency", data)
        with pytest.raises(ProfileValidationError, match="Crawl.BatchSize"):
            load_profile(path)

    def test_batch_size_exceeding_queue_bound_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Crawl": {"BatchSize": 8, "MaxQueuedRequestsPerLane": 4}}
        path = _write(tmp_path, "bad_batch_queue", data)
        with pytest.raises(ProfileValidationError, match="Crawl.BatchSize"):
            load_profile(path)

    def test_cycles_per_bmc_times_batch_exceeding_queue_bound_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {
            "Crawl": {"BatchSize": 8, "MaxQueuedRequestsPerLane": 16},
            "Refresh": {"MaxConcurrentCyclesPerBmc": 4},
        }
        path = _write(tmp_path, "bad_product", data)
        with pytest.raises(ProfileValidationError, match="MaxConcurrentCyclesPerBmc"):
            load_profile(path)

    def test_crawl_max_depth_parses_and_defaults(self, tmp_path: Path) -> None:
        """`research.md` Group 5 (item 3): `Tuning.Crawl.MaxDepth` — a real
        configured value, never only a hard-coded literal in `pipeline.py`."""
        data = copy.deepcopy(MINIMAL_VALID)
        path = _write(tmp_path, "default_max_depth", data)
        profile = load_profile(path)
        assert profile.tuning.crawl.max_depth == 4  # default

        data["Tuning"] = {"Crawl": {"MaxDepth": 7}}
        path = _write(tmp_path, "custom_max_depth", data)
        profile = load_profile(path)
        assert profile.tuning.crawl.max_depth == 7

    def test_crawl_max_depth_out_of_range_rejected(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"Crawl": {"MaxDepth": 0}}
        path = _write(tmp_path, "bad_max_depth", data)
        with pytest.raises(ProfileValidationError, match="Crawl.MaxDepth"):
            load_profile(path)

    def test_snapshot_bytes_exceeding_total_snapshot_bytes_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {
            "Cache": {"MaxSnapshotBytesPerLane": 200_000_000, "MaxTotalSnapshotBytes": 104857600}
        }
        path = _write(tmp_path, "bad_snapshot_total", data)
        with pytest.raises(ProfileValidationError, match="MaxSnapshotBytesPerLane"):
            load_profile(path)

    def test_snapshot_bytes_exceeding_in_flight_candidate_bytes_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {
            "Cache": {"MaxSnapshotBytesPerLane": 200_000_000, "MaxInFlightCandidateBytes": 104857600}
        }
        path = _write(tmp_path, "bad_snapshot_inflight", data)
        with pytest.raises(ProfileValidationError, match="MaxSnapshotBytesPerLane"):
            load_profile(path)

    def test_response_bytes_exceeding_in_flight_response_bytes_fails(self, tmp_path: Path) -> None:
        data = copy.deepcopy(MINIMAL_VALID)
        data["Tuning"] = {"MaxResponseBytes": 90_000_000, "IO": {"MaxInFlightResponseBytes": 67108864}}
        path = _write(tmp_path, "bad_response_bytes", data)
        with pytest.raises(ProfileValidationError, match="MaxResponseBytes"):
            load_profile(path)


class TestProcessWideConsistency:
    def test_matching_process_wide_keys_across_profiles_loads(self, tmp_path: Path) -> None:
        _write(tmp_path, "one", MINIMAL_VALID)
        _write(tmp_path, "two", MINIMAL_VALID)
        profiles = validate_profiles_directory(tmp_path)
        assert set(profiles) == {"one", "two"}

    def test_mismatched_process_wide_key_fails_startup(self, tmp_path: Path) -> None:
        _write(tmp_path, "one", MINIMAL_VALID)
        two = copy.deepcopy(MINIMAL_VALID)
        two["Tuning"] = {"TargetConcurrency": 16}
        _write(tmp_path, "two", two)
        with pytest.raises(ProfileValidationError, match="TargetConcurrency"):
            validate_profiles_directory(tmp_path)

    def test_mismatch_error_never_includes_auth_values(self, tmp_path: Path) -> None:
        one = copy.deepcopy(MINIMAL_VALID)
        one["Auth"]["Password"] = "super-secret-value-one"
        _write(tmp_path, "one", one)
        two = copy.deepcopy(MINIMAL_VALID)
        two["Auth"]["Password"] = "super-secret-value-two"
        two["Tuning"] = {"TargetConcurrency": 16}
        _write(tmp_path, "two", two)
        with pytest.raises(ProfileValidationError) as exc_info:
            validate_profiles_directory(tmp_path)
        message = str(exc_info.value)
        assert "super-secret-value-one" not in message
        assert "super-secret-value-two" not in message


class TestStartupWiringNotJustHelper:
    """`validate_profiles_directory` itself was already well-tested above —
    but that alone is a "helper-only" test: the real production defect is
    that nothing in the router/runtime ever CALLED it, so whichever config
    a request named first silently became the process-wide Tuning source
    (`_get_registry`'s old lazy-build-from-first-profile path). This class
    exercises the actual wiring function the FastAPI lifespan now calls."""

    def test_startup_wiring_rejects_mismatched_configs_directory(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.routers import prometheus as prometheus_router

        monkeypatch.setattr(prometheus_router, "_TARGET_REGISTRY", None)
        monkeypatch.setattr(prometheus_router, "_VALIDATED_PROFILES", None)
        _write(tmp_path, "one", MINIMAL_VALID)
        two = copy.deepcopy(MINIMAL_VALID)
        two["Tuning"] = {"TargetConcurrency": 16}
        _write(tmp_path, "two", two)

        with pytest.raises(ProfileValidationError, match="TargetConcurrency"):
            prometheus_router.startup_validate_and_build_registry(str(tmp_path))
        # A rejected startup must never leave a half-built registry behind
        # for a later request to silently pick up.
        assert prometheus_router._TARGET_REGISTRY is None

    def test_startup_wiring_builds_registry_from_shared_tuning(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.routers import prometheus as prometheus_router

        monkeypatch.setattr(prometheus_router, "_TARGET_REGISTRY", None)
        monkeypatch.setattr(prometheus_router, "_VALIDATED_PROFILES", None)
        custom = copy.deepcopy(MINIMAL_VALID)
        custom["Tuning"] = {"TargetConcurrency": 16}
        _write(tmp_path, "one", custom)
        _write(tmp_path, "two", custom)

        registry, shutdown_grace = prometheus_router.startup_validate_and_build_registry(str(tmp_path))
        assert registry is prometheus_router._TARGET_REGISTRY
        assert registry.admission.max_parallel_targets == 50  # Tuning.MaxParallelTargets default
        assert shutdown_grace == 30.0  # Tuning.Shutdown.GraceSeconds default


@pytest.mark.parametrize("interval", [1, 300, 600, 86400])
def test_slow_refresh_interval_configuration(tmp_path, interval):
    data = {**MINIMAL_VALID, "Tuning": {"Slow": {"RefreshIntervalSeconds": interval, "TTLSeconds": 30}}}
    profile = load_profile(_write(tmp_path, "sample", data))
    assert profile.tuning.slow.refresh_interval_seconds == interval
    assert profile.tuning.slow.ttl_seconds == 30


@pytest.mark.parametrize("interval", [0, -1, 86401, True, "600", 1.5])
def test_invalid_slow_refresh_interval(tmp_path, interval):
    data = {**MINIMAL_VALID, "Tuning": {"Slow": {"RefreshIntervalSeconds": interval}}}
    with pytest.raises(ProfileValidationError):
        load_profile(_write(tmp_path, "sample", data))
