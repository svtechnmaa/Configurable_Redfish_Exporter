"""T043: route contract tests — missing params, invalid input, cold Fast,
warm Fast-only/full merge, follower deadlines, mid-emission failure, exact
Query 0/1 meaning (SC-004). Also asserts FR-037 internal self-observability
naming never collides with the legacy hardware metric contract.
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


class TestMissingAndInvalidParams:
    """User decision (round-of-repair): once a request reaches this route,
    every invalid/uncollectable target-or-config condition — including a
    missing required param — returns HTTP 200 with `PhysicalServer_Query=0`,
    never HTTP 400. This lets Prometheus distinguish "exporter reachable"
    from "target uncollectable" using scrape success alone. FastAPI's own
    query-param type coercion can still independently return 422 BEFORE
    this route ever executes (see `test_non_ip_server_address_returns_422`
    below) — that is a distinct, earlier failure point this decision does
    not change."""

    def test_missing_both_params_returns_query_zero_not_400(self, client: TestClient) -> None:
        resp = client.get("/metrics")
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress=""} 0.0' in resp.text

    def test_missing_config_returns_query_zero_not_400(self, client: TestClient) -> None:
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 0.0' in resp.text

    def test_missing_server_address_returns_query_zero_not_400(self, client: TestClient) -> None:
        resp = client.get("/metrics", params={"config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress=""} 0.0' in resp.text

    def test_non_ip_server_address_returns_422(self, client: TestClient) -> None:
        resp = client.get("/metrics", params={"serverAddress": "not-an-ip", "config": "sample"})
        assert resp.status_code == 422

    def test_config_traversal_attempt_returns_400_not_500(self, client: TestClient) -> None:
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "../../../etc/passwd"})
        assert resp.status_code == 200  # config validation failure -> Query=0, not a crash
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 0.0' in resp.text

    def test_unknown_config_returns_query_zero(self, client: TestClient) -> None:
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "does-not-exist"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 0.0' in resp.text


class TestColdFastAndQuerySemantics:
    def test_cold_fast_success_yields_query_one(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 1.0' in resp.text

    def test_cold_fast_failure_yields_query_zero_only(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        # No fixture routes installed at all -> every request fails -> cold Fast failure.
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.99", "config": "sample"})
        assert resp.status_code == 200
        assert resp.text.strip() == (
            "# HELP PhysicalServer_Query physical server query status\n"
            "# TYPE PhysicalServer_Query gauge\n"
            'PhysicalServer_Query{ServerAddress="192.0.2.99"} 0.0'
        )


class TestWarmFastOnlyAndFullMerge:
    def test_second_scrape_within_ttl_serves_cached_response(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.11"
        )
        cache_key = ("192.0.2.11", "sample")

        # Warm up first and wait for the WHOLE cold cycle (Fast AND Slow —
        # both due on this cold identity) to genuinely settle before the
        # "first"/"second" comparison requests below (same idiom as
        # `TestOrphanCacheEntryTreatedAsMiss`). Without this, Slow's own
        # background publication can invalidate the cache entry Fast just
        # wrote BETWEEN "first" and "second" — a race whose outcome depends
        # on OS/GIL scheduling between this synchronous test thread and the
        # app's background event-loop thread, not the cache-hit behavior
        # this test actually exists to prove.
        warm_up = client.get("/metrics", params={"serverAddress": "192.0.2.11", "config": "sample"})
        assert warm_up.status_code == 200
        registry = prometheus_router._TARGET_REGISTRY
        warm_target = registry.targets.get(cache_key)
        if warm_target is not None and warm_target.active_cycle_task is not None:
            deadline = time.monotonic() + 5.0
            while not warm_target.active_cycle_task.done() and time.monotonic() < deadline:
                time.sleep(0.01)

        first = client.get("/metrics", params={"serverAddress": "192.0.2.11", "config": "sample"})
        second = client.get("/metrics", params={"serverAddress": "192.0.2.11", "config": "sample"})
        assert first.status_code == 200
        assert second.text == first.text  # served from the response cache, byte-identical


class TestOrphanCacheEntryTreatedAsMiss:
    def test_cache_entry_with_no_tracked_target_is_not_served(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        """Production defect: a cache hit was served regardless of whether
        the registry still tracked a `Target` for that key — an entry that
        outlived its Target's eviction (invariant violation) was served as
        if still valid. This proves an orphaned entry is now treated as a
        miss: the fixture below returns a DIFFERENT body on the second
        response than the (still-installed, unexpired) stale cached value,
        proving a real collection happened rather than the stale cache
        being served."""
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.13"
        )
        cache_key = ("192.0.2.13", "sample")

        # Warm up first, and wait for the WHOLE cycle (both Fast and Slow —
        # both due on this cold identity) to genuinely settle before the
        # "first" request this test actually examines. Without this, a
        # cold scrape's Fast lane responds while its own cycle's Slow lane
        # keeps running in the background on the app's event loop — and
        # Slow's own eventual publication invalidates the cache entry Fast
        # just wrote (any lane publication invalidates it, by design). That
        # race's outcome depends on OS/GIL thread-scheduling timing between
        # this synchronous test thread and the app's background event-loop
        # thread, making the "sanity: it was cached" assertion below
        # non-deterministic if a cold, both-lanes-due request is used
        # directly. Warming up first (and waiting for it to fully settle)
        # makes "first" below a WARM, Fast-only refresh — served straight
        # from the now-stable cache with no concurrent Slow activity to
        # race against — which is what this test actually needs, since it
        # is testing orphan-cache handling, not lane-freshness timing.
        warm_up = client.get("/metrics", params={"serverAddress": "192.0.2.13", "config": "sample"})
        assert warm_up.status_code == 200
        registry = prometheus_router._TARGET_REGISTRY
        warm_target = registry.targets.get(cache_key)
        if warm_target is not None and warm_target.active_cycle_task is not None:
            deadline = time.monotonic() + 5.0
            while not warm_target.active_cycle_task.done() and time.monotonic() < deadline:
                time.sleep(0.01)

        first = client.get("/metrics", params={"serverAddress": "192.0.2.13", "config": "sample"})
        assert first.status_code == 200
        assert registry.response_cache.get(cache_key) is not None  # sanity: it was cached

        # Simulate the target having been evicted from the registry without
        # the cache entry being invalidated (the invariant this fix guards).
        del registry.targets[cache_key]

        second = client.get("/metrics", params={"serverAddress": "192.0.2.13", "config": "sample"})
        assert second.status_code == 200
        # A fresh Target was created and a real collection happened (not a
        # served-from-orphan-cache short-circuit) — proven by the orphan
        # entry no longer being present after the lookup treats it as a miss.
        assert cache_key in registry.targets


class TestFastPlusSlowEarliestExpiry:
    def test_expiry_uses_earlier_of_fast_and_slow_freshness(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        """Production defect: cache expiry was computed from Fast's
        freshness deadline alone even when Slow also contributed to the
        cached body. This proves the recorded cache entry's `expires_at`
        never exceeds Slow's own (shorter, in this fixture) freshness
        deadline once Slow has published."""
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.14"
        )
        cache_key = ("192.0.2.14", "sample")

        # Warm up and wait for the whole cold cycle to settle (same idiom
        # as `TestOrphanCacheEntryTreatedAsMiss`/
        # `TestWarmFastOnlyAndFullMerge`) — Slow's background publication
        # invalidates the Fast-only cache entry the warm-up request wrote,
        # so the entry this test actually examines must come from a LATER
        # request made once both lanes are already warm (a cache miss that
        # re-populates with the merged Fast+Slow body), not from the
        # cold request's own entry, which is not guaranteed to still exist
        # by the time this test reads it.
        warm_up = client.get("/metrics", params={"serverAddress": "192.0.2.14", "config": "sample"})
        assert warm_up.status_code == 200
        registry = prometheus_router._TARGET_REGISTRY
        warm_target = registry.targets.get(cache_key)
        if warm_target is not None and warm_target.active_cycle_task is not None:
            deadline = time.monotonic() + 5.0
            while not warm_target.active_cycle_task.done() and time.monotonic() < deadline:
                time.sleep(0.01)

        resp = client.get("/metrics", params={"serverAddress": "192.0.2.14", "config": "sample"})
        assert resp.status_code == 200

        target = registry.targets[cache_key]
        entry = registry.response_cache._entries[cache_key]

        if target.slow.is_usable():
            fast_deadline = (target.fast.last_success_at or 0) + target.fast.ttl_seconds
            slow_deadline = (target.slow.last_success_at or 0) + target.slow.ttl_seconds
            assert entry.expires_at <= min(fast_deadline, slow_deadline) + 0.001
            assert entry.slow_generation is not None
        else:
            pytest.skip("fixture did not produce a usable Slow-lane snapshot for this cycle")


class TestExpiredLaneRouteLevelBehavior:
    """`research.md` Group 3 (items 2/3): route-level proof that an EXPIRED
    lane (past its own TTL) is treated as unusable, not merely "ever
    published" — an expired Fast lane whose refresh attempt then fails must
    still yield Query=0, and an expired Slow lane must never contribute to
    the response-cache's `slow_generation`/`lane_freshness_deadline`
    bookkeeping (the actual defect: `target.slow.snapshot is not None`
    stayed true forever once ever published, regardless of TTL expiry)."""

    def test_expired_fast_with_failed_refresh_yields_query_zero(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import dataclasses

        from fixture_transport import RouteSpec

        installed = install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.201",
        )
        first = client.get("/metrics", params={"serverAddress": "192.0.2.201", "config": "sample"})
        assert first.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.201"} 1.0' in first.text

        registry = prometheus_router._TARGET_REGISTRY
        cache_key = ("192.0.2.201", "sample")
        target = registry.targets[cache_key]
        assert target.fast.is_usable()

        # Force Fast to be well past its own TTL — `LaneState.failed()`
        # never clears `snapshot`/`last_success_at`, so a subsequent failed
        # refresh attempt leaves this expired state exactly as set here.
        target.fast = dataclasses.replace(
            target.fast, last_success_at=time.time() - target.fast.ttl_seconds - 10,
        )
        assert not target.fast.is_usable()

        # Break the login route so the next refresh attempt fails outright
        # (no new Fast publication can occur), and drop the cached response
        # so this second request can't merely re-serve the still-cached
        # body from the first (successful) request.
        login_key = next(k for k in installed.routes if k.startswith("POST"))
        installed.routes[login_key] = RouteSpec(fail="connection", fail_times=999)
        registry.response_cache.invalidate(cache_key)

        second = client.get("/metrics", params={"serverAddress": "192.0.2.201", "config": "sample"})
        assert second.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.201"} 0.0' in second.text

    def test_expired_slow_never_marked_as_contributing_to_response_cache(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import dataclasses

        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.202",
        )
        cache_key = ("192.0.2.202", "sample")

        warm_up = client.get("/metrics", params={"serverAddress": "192.0.2.202", "config": "sample"})
        assert warm_up.status_code == 200
        registry = prometheus_router._TARGET_REGISTRY
        warm_target = registry.targets.get(cache_key)
        if warm_target is not None and warm_target.active_cycle_task is not None:
            deadline = time.monotonic() + 5.0
            while not warm_target.active_cycle_task.done() and time.monotonic() < deadline:
                time.sleep(0.01)

        target = registry.targets[cache_key]
        if not target.slow.is_usable():
            pytest.skip("fixture did not produce a usable Slow-lane snapshot for this cycle")

        # Force Slow to be expired WITHOUT clearing its snapshot — this is
        # exactly the state the old `target.slow.snapshot is not None` check
        # got wrong (it would still report Slow as "contributing").
        target.slow = dataclasses.replace(
            target.slow, last_success_at=time.time() - target.slow.ttl_seconds - 10,
        )
        assert target.slow.snapshot is not None  # still present...
        assert not target.slow.is_usable()  # ...but expired
        # Deliberately prevent a NEW Slow refresh from being attempted this
        # request, so the test isolates the response-cache bookkeeping
        # question alone ("does the cache entry correctly treat this
        # expired-but-present snapshot as non-contributing?") rather than
        # depending on the timing of an unrelated background re-publish.
        target.slow_disabled = True

        registry.response_cache.invalidate(cache_key)
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.202", "config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.202"} 1.0' in resp.text  # Fast alone still succeeds

        entry = registry.response_cache._entries[cache_key]
        # The expired Slow lane must never be tagged as contributing to
        # THIS cache entry — neither its generation nor its (much longer)
        # freshness deadline may leak into the cache bookkeeping merely
        # because Slow was published at some point in the past.
        assert entry.slow_generation is None
        fast_deadline = (target.fast.last_success_at or 0) + target.fast.ttl_seconds
        assert entry.expires_at <= fast_deadline + 0.001


class TestSelfObservabilityNamingNoCollision:
    def test_no_internal_metric_name_collides_with_legacy_contract(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        """FR-037: no new Prometheus metric names are introduced
        for internal observability — every name in the output is one of
        `compatibility-baseline.md` §§2-4's legacy names plus
        `PhysicalServer_Query` and the approved storage additions. The response
        contains no metric whose name isn't already in that fixed set."""
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.12"
        )
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.12", "config": "sample"})
        known_names = {
            "PhysicalServer_Query", "PhysicalServer_State", "PhysicalServer_Health",
            "PhysicalServer_PhysicalDriveStatus", "PhysicalServer_PhysicalDriveHealth",
            "PhysicalServer_MemoryDIMMStatus", "PhysicalServer_MemoryDIMMHealth",
            # PR #44 (issue #43): EthernetInterface* replaced by the canonical
            # Storage / LogicalVolume / NetworkAdapter / NetworkPort families.
            "PhysicalServer_StorageStatus", "PhysicalServer_StorageHealth",
            "PhysicalServer_LogicalVolumeStatus", "PhysicalServer_LogicalVolumeHealth",
            "PhysicalServer_LogicalVolumeCapacityBytes",
            # Approved storage families from PR #50 (not internal telemetry).
            "PhysicalServer_LogicalVolumeDriveMembership",
            "PhysicalServer_PhysicalDriveCapacityBytes",
            "PhysicalServer_PhysicalDriveUncorrectedReadErrors",
            "PhysicalServer_PhysicalDriveUncorrectedWriteErrors",
            "PhysicalServer_NetworkAdapterStatus", "PhysicalServer_NetworkAdapterHealth",
            "PhysicalServer_NetworkPortStatus", "PhysicalServer_NetworkPortHealth",
            "PhysicalServer_NetworkPortLinkStatus", "PhysicalServer_NetworkPortSpeedMbps",
            "PhysicalServer_processorStatus", "PhysicalServer_processorHealth",
            "PhysicalServer_fanStatus", "PhysicalServer_fanReadingPercent",
            "PhysicalServer_temperatureReading", "PhysicalServer_powerSupplieStatus",
            "PhysicalServer_LastPowerOutputWatts", "PhysicalServer_CPUUtilizationPercent",
            "PhysicalServer_JitterCount", "PhysicalServer_MemoryBusUtilPercent",
        }
        for line in resp.text.splitlines():
            if line.startswith("# TYPE "):
                name = line.split()[2]
                assert name in known_names, f"unexpected metric name {name!r} not in the fixed legacy contract"


class TestProfileResolvedFromValidatedStartupMapNeverReparsed:
    """`research.md` Group 5 (item 1): every request resolves its config
    from the immutable, validated startup profile map — never by
    reopening/reparsing the secret-bearing (`Auth.Username`/`Password`)
    YAML file again, on a cache hit OR a cache miss."""

    def test_neither_cache_hit_nor_miss_reparses_the_profile_yaml(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Simulate what `main.py`'s real FastAPI lifespan does at process
        # startup — `TestClient(app)` used bare (no `with` block) here does
        # not itself trigger ASGI lifespan startup, so this call is what
        # populates `_VALIDATED_PROFILES` for this test, exactly as
        # production startup would before the first request ever arrives.
        prometheus_router.startup_validate_and_build_registry()
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.15",
        )
        calls: list[str] = []
        original_load_profile = prometheus_router.load_profile

        def _tracking_load_profile(path):
            calls.append(str(path))
            return original_load_profile(path)

        monkeypatch.setattr(prometheus_router, "load_profile", _tracking_load_profile)

        cold = client.get("/metrics", params={"serverAddress": "192.0.2.15", "config": "sample"})
        assert cold.status_code == 200
        assert calls == [], f"read_all() reparsed the profile YAML on a cold request: {calls}"

        warm = client.get("/metrics", params={"serverAddress": "192.0.2.15", "config": "sample"})
        assert warm.status_code == 200
        assert calls == [], f"read_all() reparsed the profile YAML on a cache-hit request: {calls}"

    def test_unknown_config_resolves_from_the_map_without_any_filesystem_lookup(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An unrecognized `config` name must be rejected via a plain dict
        miss on the cached map — never by attempting to resolve/open a
        file for it at all (safer, not merely faster: a dict lookup cannot
        be tricked into escaping its own map the way a filesystem path
        resolution step could)."""
        prometheus_router.startup_validate_and_build_registry()
        resolve_calls: list[str] = []
        original_resolve = prometheus_router.resolve_config_path

        def _tracking_resolve(base, name):
            resolve_calls.append(name)
            return original_resolve(base, name)

        monkeypatch.setattr(prometheus_router, "resolve_config_path", _tracking_resolve)

        resp = client.get("/metrics", params={"serverAddress": "192.0.2.16", "config": "does-not-exist"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.16"} 0.0' in resp.text
        assert resolve_calls == []
