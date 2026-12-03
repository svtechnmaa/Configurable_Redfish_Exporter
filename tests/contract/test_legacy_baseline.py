"""T004: freeze the pre-redesign compatibility baseline.

Every assertion here targets **today's unmodified** `prometheus.py` /
`rawCollector.py` / `dataReconstruction.py` (commit
`bd5544c6c5dafc6b356b892ee5ade1e02aff6051`, see
`tests/fixtures/legacy_source_manifest.json`). These tests must keep passing
unchanged until the redesign explicitly rewires `prometheus.py` (T046) and
is proven byte-for-byte compatible (T047's re-run of this exact file).
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from redfish_collector.core import rawCollector
from redfish_collector.main import app
from redfish_collector.routers import prometheus as prometheus_router
from fixture_transport import install_fixture_transport

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"
LEGACY_TEMPLATES_DIR = str(REPO_ROOT / "tests" / "fixtures" / "legacy_templates") + "/"
MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_source_manifest.json"


@pytest.fixture(autouse=True)
def _clear_cache():
    """prometheus.py's module-level TargetRegistry (response cache + every
    tracked Target) must not leak state between tests."""
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None
    yield
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _golden(name: str) -> str:
    return (GOLDEN_DIR / name).read_text(encoding="utf-8")


def _wait_for_slow_publication(canonical_ip: str, *, timeout_seconds: float = 5.0) -> None:
    """The redesigned router (`research.md` §B, controlling decision #7)
    returns a cold scrape's response after Fast alone — Slow continues as
    background work. This golden file was captured against the FULL
    (Fast+Slow) merged output, matching what today's exporter produces once
    Slow has ALSO published — so this test's second, comparison-bearing
    request must wait for that background Slow publication first rather
    than assume it already finished within the first request's own
    synchronous response (a scheduling-order accident the redesign no
    longer preserves, not a documented guarantee)."""
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        registry = prometheus_router._TARGET_REGISTRY
        if registry is not None:
            target = registry.targets.get((canonical_ip, "sample"))
            if target is not None and target.slow.is_usable():
                return
        time.sleep(0.01)
    raise AssertionError(f"Slow never published for {canonical_ip!r} within {timeout_seconds}s")


class TestFrozenBaselineManifest:
    def test_baseline_commit_is_untouched(self) -> None:
        manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        assert manifest["baseline_commit"] == "bd5544c6c5dafc6b356b892ee5ade1e02aff6051"

    def test_checksums_match_frozen_baseline_commit(self) -> None:
        """Checks against the FROZEN commit's content via `git show` (read-only),
        never the live working tree — the whole point of T004's manifest is
        that the three source files are expected to diverge from this frozen
        snapshot as later tasks (T027 onward) implement the redesign; only
        the frozen commit's own content must match its own recorded checksum."""
        import hashlib
        import subprocess

        manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        commit = manifest["baseline_commit"]
        for rel_path, expected in manifest["files"].items():
            result = subprocess.run(
                ["git", "show", f"{commit}:{rel_path}"],
                cwd=REPO_ROOT, capture_output=True, check=True,
            )
            actual = hashlib.sha256(result.stdout).hexdigest()
            assert actual == expected, f"{rel_path} at frozen commit {commit} no longer matches its recorded checksum"


class TestGoldenCompatibility:
    """SC-001: byte-for-byte Prometheus-text output for both vendor fixtures."""

    def test_hpe_gen11_matches_golden(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        first = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert first.status_code == 200
        _wait_for_slow_publication("192.0.2.10")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert resp.status_code == 200
        assert resp.text == _golden("hpe_gen11.prom")

    def test_dell_r650_matches_golden(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "dell_r650" / "fixture.yml", host="192.0.2.20"
        )
        first = client.get("/metrics", params={"serverAddress": "192.0.2.20", "config": "sample"})
        assert first.status_code == 200
        _wait_for_slow_publication("192.0.2.20")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.20", "config": "sample"})
        assert resp.status_code == 200
        assert resp.text == _golden("dell_r650.prom")


class TestHTTPFailureClasses:
    """compatibility-baseline.md §1: the three distinct current failure classes."""

    def test_missing_params_returns_query_zero_not_400(self, client: TestClient) -> None:
        """User decision (round-of-repair): missing required params is an
        invalid-request condition reaching this route, so it returns HTTP
        200 with `PhysicalServer_Query=0` like every other invalid/
        uncollectable target-or-config condition — never HTTP 400. See
        `tests/contract/test_http_metrics_contract.py::TestMissingAndInvalidParams`
        for the full set of equivalent cases."""
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.30"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.30"} 0.0' in resp.text

    def test_pre_loop_failure_returns_query_zero_only(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Missing `Auth` in the config is an explicit pre-loop failure branch:
        Query=0 and nothing else, with zero BMC contact (no fixture transport
        installed at all — a real network attempt here would error loudly,
        proving no request was made)."""
        monkeypatch.setattr(prometheus_router, "templateDir", LEGACY_TEMPLATES_DIR)
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.40", "config": "no_auth"})
        assert resp.status_code == 200
        assert resp.text.strip() == (
            "# HELP PhysicalServer_Query physical server query status\n"
            "# TYPE PhysicalServer_Query gauge\n"
            'PhysicalServer_Query{ServerAddress="192.0.2.40"} 0.0'
        )

    def test_mid_loop_exception_leaves_partial_metrics(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A duplicate metric Name raises inside the per-metric loop, after the
        first metric already registered and .set(). The response must still
        be 200 with Query=0, but — unlike the pre-loop class above — the
        already-emitted first metric remains present (compatibility-baseline
        §1's documented, not-only-Query=0, partial-metric behavior)."""
        monkeypatch.setattr(prometheus_router, "templateDir", LEGACY_TEMPLATES_DIR)
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.50"
        )
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.50", "config": "mid_loop_exception"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.50"} 0.0' in resp.text
        assert "PhysicalServer_State" in resp.text
        assert 'PhysicalServer_State{ServerAddress="192.0.2.50"} 0.0' in resp.text
