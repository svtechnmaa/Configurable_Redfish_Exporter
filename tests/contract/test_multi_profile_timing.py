"""Two deployment profiles in ONE exporter process, through the production
startup -> /metrics -> refresh-cycle path (fixture transport only; no BMC).

Each target must use the timing of the profile its `config` resolves to —
never the first-loaded profile's — while the registry, its budgets and the
per-BMC coordinator stay single and shared.
"""
import asyncio
import json
import logging
import sys
import time
from dataclasses import replace
from pathlib import Path

import httpx2
import pytest

from redfish_collector.main import app
from redfish_collector.core.targets import cycle_callbacks
from redfish_collector.core.targets.refresh_context import Lane
from redfish_collector.routers import prometheus as router
from fixture_transport import FixtureSession
from test_raw_capture import HOST, reset, setup  # shared fixture-only transport

sys.path.insert(0, str(Path(__file__).parents[1] / "unit"))
from test_profile_timing_isolation import TIMING_1, TIMING_2, observed, write_profiles  # noqa: E402

P1 = (30, 15, 900, 90)
P2 = (60, 30, 1200, 180)


async def scrape(config, level="info"):
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://testserver") as client:
        response = await client.get("/metrics", params={"serverAddress": HOST, "config": config, "loglevel": level})
    target = router._TARGET_REGISTRY.targets[(HOST, config)]
    if target.active_cycle_task:
        await asyncio.wait_for(asyncio.shield(target.active_cycle_task), 30)
    return response, target


def start(monkeypatch, tmp_path, timings):
    installed = setup(monkeypatch, tmp_path, raw=False)
    configs = tmp_path / "configs"
    configs.mkdir()
    write_profiles(configs, timings)
    router.startup_validate_and_build_registry(str(configs))
    return installed


def query_ok(response) -> bool:
    return f'PhysicalServer_Query{{ServerAddress="{HOST}"}} 1.0' in response.text


@pytest.mark.anyio
@pytest.mark.parametrize("names,scrape_order", [
    (("profile1", "profile2"), ("profile1", "profile2")),
    (("profile1", "profile2"), ("profile2", "profile1")),
    # Reverse the association: the first-LOADED file now holds the longer timing.
    (("zzz", "aaa"), ("zzz", "aaa")),
])
async def test_same_bmc_two_profiles_each_use_own_timing(monkeypatch, tmp_path, names, scrape_order):
    short, long_ = names
    start(monkeypatch, tmp_path, {short: TIMING_1, long_: TIMING_2})
    targets = {}
    for config in scrape_order:
        response, targets[config] = await scrape(config)
        assert response.status_code == 200 and query_ok(response)
    assert observed(targets[short]) == P1
    assert observed(targets[long_]) == P2

    registry = router._TARGET_REGISTRY
    assert targets[short] is not targets[long_]
    assert targets[short].slow.snapshot is not targets[long_].slow.snapshot
    assert list(registry.bmc_coordinators) == [HOST]  # one shared per-BMC coordinator
    # Slow publication invalidated each body; a warm scrape repopulates
    # independent response-cache entries per (IP, config).
    for config in names:
        await scrape(config)
    assert registry.response_cache.get((HOST, short)) is not None
    assert registry.response_cache.get((HOST, long_)) is not None
    registry.response_cache.invalidate((HOST, short))
    assert registry.response_cache.get((HOST, long_)) is not None


@pytest.mark.anyio
async def test_concurrent_scrapes_two_profiles_same_bmc_share_per_bmc_limits(monkeypatch, tmp_path):
    start(monkeypatch, tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})
    in_flight = peak = 0
    original_perform = FixtureSession._perform

    async def counting_perform(self, method, url):
        # Runs after dispatcher admission; the sleep forces both profiles'
        # requests to overlap at the (shared) BMC.
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            await asyncio.sleep(0.01)
            return await original_perform(self, method, url)
        finally:
            in_flight -= 1

    monkeypatch.setattr(FixtureSession, "_perform", counting_perform)
    (r1, t1), (r2, t2) = await asyncio.gather(scrape("profile1"), scrape("profile2"))
    assert query_ok(r1) and query_ok(r2)
    assert observed(t1) == P1 and observed(t2) == P2
    assert list(router._TARGET_REGISTRY.bmc_coordinators) == [HOST]
    capacity = router._VALIDATED_PROFILES["profile1"].tuning.target_concurrency
    # One shared per-BMC dispatcher: both profiles' requests together never
    # exceed the per-BMC capacity (a per-profile coordinator would allow 2x).
    assert 1 < peak <= capacity


@pytest.mark.anyio
async def test_fast_follower_wait_uses_each_profiles_fast_deadline(monkeypatch, tmp_path):
    start(monkeypatch, tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})
    waits = []
    original = router.join_lane

    async def recording_join(context, lane, *, deadline_seconds):
        waits.append((context.target_key[1], lane, deadline_seconds))
        return await original(context, lane, deadline_seconds=deadline_seconds)

    monkeypatch.setattr(router, "join_lane", recording_join)
    await scrape("profile2")
    await scrape("profile1")
    assert waits == [("profile2", Lane.FAST, 30), ("profile1", Lane.FAST, 15)]


@pytest.mark.anyio
async def test_cycle_deadline_enforced_per_profile(monkeypatch, tmp_path, caplog):
    """The deadline that actually bounds lane work is the per-profile
    `Cycle.MaxDurationSeconds` (requests receive `context.cycle_deadline`).
    Same simulated 3 s Slow collection: started then cut off under a 2 s
    cycle, published under a 30 s cycle. Durations are shrunk below the
    validated minimum via `replace()` purely to keep the test fast."""
    start(monkeypatch, tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})
    validated = router._VALIDATED_PROFILES
    for name, seconds in (("profile1", 2.0), ("profile2", 30.0)):
        tuning = validated[name].tuning
        validated[name] = replace(validated[name], tuning=replace(
            tuning, cycle=replace(tuning.cycle, max_duration_seconds=seconds)))

    remaining = {"profile1": [], "profile2": []}
    original_fetch = cycle_callbacks.raw_fetch

    def make_fetch(config):
        async def recording_fetch(*args, **kwargs):
            remaining[config].append(kwargs["deadline"] - time.monotonic())
            return await original_fetch(*args, **kwargs)
        return recording_fetch

    original_slow = cycle_callbacks.run_slow_lane
    slow_entered = []

    async def slow_collection(*args, **kwargs):
        slow_entered.append(kwargs["server_address"])
        await asyncio.sleep(3.0)
        return await original_slow(*args, **kwargs)

    monkeypatch.setattr(cycle_callbacks, "run_slow_lane", slow_collection)
    caplog.set_level(logging.WARNING)
    results = {}
    for config in ("profile1", "profile2"):
        monkeypatch.setattr(cycle_callbacks, "raw_fetch", make_fetch(config))
        response, target = await scrape(config)
        assert query_ok(response)  # Fast fits within both cycle budgets
        results[config] = target

    # Both Slow jobs genuinely started: profile1's was cut off mid-flight,
    # not merely refused for lack of start budget.
    assert slow_entered == [HOST, HOST]
    assert remaining["profile1"] and max(remaining["profile1"]) <= 2.0
    assert remaining["profile2"] and min(remaining["profile2"]) > 2.0
    assert results["profile1"].slow.snapshot is None and results["profile1"].slow.generation == 0
    assert results["profile2"].slow.generation == 1 and results["profile2"].slow.is_usable()
    failures = [r for r in caplog.records if getattr(r, "event", None) == "slow_collection_failed"]
    assert [(r.profile, r.error_type, r.cycle_deadline_seconds) for r in failures] == [
        ("profile1", "TimeoutError", 2.0)]
    assert "insufficient remaining" not in failures[0].getMessage()


@pytest.mark.anyio
async def test_single_sample_profile_keeps_default_timing(monkeypatch, tmp_path):
    start(monkeypatch, tmp_path, {"sample": {}})
    response, target = await scrape("sample")
    assert query_ok(response)
    assert observed(target) == P1  # shipped sample defaults: 30/15, 900/90
    assert target.slow.generation == 1


@pytest.mark.anyio
async def test_slow_failure_logged_once_per_attempt_not_per_component(monkeypatch, tmp_path, caplog):
    from redfish_collector.core.lanes.slow import SlowLaneError

    start(monkeypatch, tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})
    attempts = 0

    async def failing_slow(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        try:
            raise ConnectionResetError("Authorization: Bearer fixture-session-token")
        except ConnectionResetError as inner:
            raise SlowLaneError("ConnectionResetError: Authorization: Bearer fixture-session-token") from inner

    monkeypatch.setattr(cycle_callbacks, "run_slow_lane", failing_slow)
    caplog.set_level(logging.WARNING)
    _, target = await scrape("profile1")
    # Stand-in for Cache.ResponseTTLSeconds elapsing: re-emit metrics.
    router._TARGET_REGISTRY.response_cache.invalidate(target.key)
    response, target = await scrape("profile1")  # Fast warm; Slow still failing
    assert query_ok(response)
    assert attempts == 2

    failures = [r for r in caplog.records if getattr(r, "event", None) == "slow_collection_failed"]
    assert len(failures) == attempts
    assert {(r.target, r.profile, r.lane) for r in failures} == {(HOST, "profile1", "slow")}
    assert len({r.cycle_id for r in failures}) == 2
    assert {r.root_error_type for r in failures} == {"ConnectionResetError"}

    unavailable = [r for r in caplog.records if getattr(r, "event", None) == "metric_component_unavailable"
                   and r.reason == "collection_failure"]
    assert len({r.component for r in unavailable}) > 1  # many components, one failure line per attempt

    # Failure handling unchanged: nothing published, error recorded.
    assert target.slow.snapshot is None and target.slow.generation == 0 and target.slow.last_error

    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "fixture-session-token" not in text
    assert "fixture-pass-profile1" not in text and "fixture-user-profile1" not in text
    for record in failures:
        json.loads(record.getMessage().split(": ", 1)[1])  # structured, parseable payload
