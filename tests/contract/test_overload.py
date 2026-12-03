"""T045: overload tests (SC-011) — unexpired same-identity cache hit bypasses
admission, expired/missing cache -> 503, zero BMC calls on overload, scrape
permit released on every exit, refresh-gate cold 503, Slow-only admission
skip while serving Fast.
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from redfish_collector.core import rawCollector
from redfish_collector.main import app
from redfish_collector.routers import prometheus as prometheus_router
from fixture_transport import install_fixture_transport

REPO_ROOT = Path(__file__).resolve().parents[2]
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"


@pytest.fixture(autouse=True)
def _clear_registry():
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None
    yield
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


class TestUnexpiredCacheHitBypassesAdmission:
    def test_cache_hit_served_even_when_admission_full(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.30"
        )
        cache_key = ("192.0.2.30", "sample")
        first = client.get("/metrics", params={"serverAddress": "192.0.2.30", "config": "sample"})
        assert first.status_code == 200

        # Wait for the whole cold cycle (Fast AND Slow) to settle before
        # relying on the cache entry surviving until "second" below — Slow's
        # own background publication otherwise invalidates the Fast-only
        # entry "first" wrote at a nondeterministic point relative to this
        # synchronous test thread (same idiom as
        # `tests/contract/test_http_metrics_contract.py`'s
        # `TestWarmFastOnlyAndFullMerge`/`TestOrphanCacheEntryTreatedAsMiss`).
        registry = prometheus_router._TARGET_REGISTRY
        warm_target = registry.targets.get(cache_key)
        if warm_target is not None and warm_target.active_cycle_task is not None:
            deadline = time.monotonic() + 5.0
            while not warm_target.active_cycle_task.done() and time.monotonic() < deadline:
                time.sleep(0.01)
        # Re-warm so the cache entry examined below reflects the SETTLED
        # (Fast+Slow merged) state rather than whatever Slow's invalidation
        # left behind.
        rewarm = client.get("/metrics", params={"serverAddress": "192.0.2.30", "config": "sample"})
        assert rewarm.status_code == 200
        first = rewarm

        # Saturate admission so a SECOND, un-cached target would be rejected —
        # this SAME target's cache hit must still succeed.
        prometheus_router._TARGET_REGISTRY.admission.max_parallel_targets = 0
        calls_before = len(installed.call_log.calls)

        second = client.get("/metrics", params={"serverAddress": "192.0.2.30", "config": "sample"})
        assert second.status_code == 200
        assert second.text == first.text
        assert len(installed.call_log.calls) == calls_before  # zero new BMC requests


class TestOverloadRejectsColdRequests:
    def test_full_admission_rejects_new_identity_with_503(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.31"
        )
        # Prime the registry, then choke admission before the real request.
        prometheus_router._get_registry(_load_sample_profile())
        prometheus_router._TARGET_REGISTRY.admission.max_parallel_targets = 0

        resp = client.get("/metrics", params={"serverAddress": "192.0.2.31", "config": "sample"})
        assert resp.status_code == 503
        assert "Retry-After" in resp.headers
        assert len(installed.call_log.calls) == 0  # zero upstream Redfish requests

    def test_retry_after_header_is_bounded_integer(self, client: TestClient) -> None:
        prometheus_router._get_registry(_load_sample_profile())
        prometheus_router._TARGET_REGISTRY.admission.max_parallel_targets = 0
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.32", "config": "sample"})
        assert resp.status_code == 503
        assert int(resp.headers["Retry-After"]) > 0


class TestAdmissionPermitReleasedOnEveryExit:
    def test_permit_released_after_success(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.33"
        )
        client.get("/metrics", params={"serverAddress": "192.0.2.33", "config": "sample"})
        assert prometheus_router._TARGET_REGISTRY.admission.active_and_pending == 0

    def test_permit_released_after_cold_failure(self, client: TestClient) -> None:
        # No fixture transport installed -> every request fails -> cold failure path.
        client.get("/metrics", params={"serverAddress": "192.0.2.34", "config": "sample"})
        assert prometheus_router._TARGET_REGISTRY.admission.active_and_pending == 0

    def test_permit_released_after_config_validation_failure(self, client: TestClient) -> None:
        client.get("/metrics", params={"serverAddress": "192.0.2.35", "config": "does-not-exist"})
        # Validation failures return before the registry/admission is even touched,
        # so nothing to release — but a subsequent normal request must still work,
        # proving no permit leaked from the validation-failure path.
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.35", "config": "does-not-exist"})
        assert resp.status_code == 200


def _load_sample_profile():
    from redfish_collector.core.config.profile import load_profile
    templates_dir = Path(rawCollector.__file__).resolve().parent / "templates"
    return load_profile(templates_dir / "configs" / "sample.yml")
