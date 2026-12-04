"""Demand-driven refresh-ahead through the production HTTP/cycle path."""
import asyncio
import json
import time
from dataclasses import replace

import httpx2
import pytest

from redfish_collector.main import app
from redfish_collector.core.lanes.slow import SlowLaneError
from redfish_collector.core.targets import cycle_callbacks
from redfish_collector.routers import prometheus as router
from test_raw_capture import HOST, reset, setup, scrape, raw_file  # shared fixture-only transport


async def request(level="info"):
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://test") as client:
        return await client.get("/metrics", params={"serverAddress": HOST, "config": "sample", "loglevel": level})


@pytest.mark.anyio
@pytest.mark.parametrize("fail", [False, True])
async def test_cache_hit_refreshes_slow_while_serving_previous_snapshot(monkeypatch, tmp_path, fail):
    setup(monkeypatch, tmp_path, raw=False)
    _, target = await scrape("info")
    # A non-default per-profile interval must be honored by the HTTP path.
    profile = router._resolve_profile("sample")
    profile = replace(profile, tuning=replace(profile.tuning, slow=replace(
        profile.tuning.slow, refresh_interval_seconds=120)))
    monkeypatch.setattr(router, "_resolve_profile", lambda config: profile)
    target.slow = replace(target.slow, last_success_at=time.time() - 119)
    original, _ = await scrape("info")
    old_state = target.slow
    cache = router._TARGET_REGISTRY.response_cache
    assert cache.get(target.key) == original.content
    assert target.active_cycle is None  # before refresh interval: no new cycle

    entered, release = asyncio.Event(), asyncio.Event()
    original_run = cycle_callbacks.run_slow_lane
    calls = 0

    async def held_slow(*args, **kwargs):
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        if fail:
            raise SlowLaneError("fixture collection failure")
        return await original_run(*args, **kwargs)

    monkeypatch.setattr(cycle_callbacks, "run_slow_lane", held_slow)
    target.slow = replace(target.slow, last_success_at=time.time() - 121)
    first = await asyncio.wait_for(request(), 5)
    await asyncio.wait_for(entered.wait(), 5)
    cycle = target.active_cycle_task
    try:
        assert first.content == original.content
        assert target.slow.snapshot is old_state.snapshot
        fast_generation = target.fast.generation
        async def unexpected_attachment(*args, **kwargs):
            pytest.fail("cache hit rejoined an already running Slow refresh")
        with monkeypatch.context() as follower_patch:
            follower_patch.setattr(router, "ensure_cycle", unexpected_attachment)
            followers = await asyncio.gather(*(request() for _ in range(3)))
        assert all(response.content == original.content for response in followers)
        assert calls == 1  # concurrent cache hits attach to existing work
        assert target.fast.generation == fast_generation  # no proactive Fast refresh
    finally:
        release.set()
        await asyncio.wait_for(cycle, 5)

    if fail:
        assert target.slow.snapshot is old_state.snapshot
        assert target.slow.generation == old_state.generation
        assert target.slow.last_error
        assert target.slow.is_usable()
        assert "MemoryDIMM" in target.canonical_snapshot()
        # Failure never extends the previous snapshot's expiration.
        assert "MemoryDIMM" not in target.canonical_snapshot(now=target.slow.last_success_at + 901)
    else:
        assert target.slow.generation == old_state.generation + 1
        assert target.slow.snapshot is not old_state.snapshot
        assert cache.get(target.key) is None  # publication invalidates old response
        assert not target.slow.is_refresh_due(120)
        refreshed = await request()
        assert refreshed.content == original.content  # unchanged metric contract


@pytest.mark.anyio
async def test_due_fast_attaches_to_running_slow_refresh(monkeypatch, tmp_path):
    installed = setup(monkeypatch, tmp_path)
    _, target = await scrape()
    await scrape()
    target.slow = replace(target.slow, last_success_at=time.time() - 601)
    entered, release = asyncio.Event(), asyncio.Event()
    original = cycle_callbacks.run_slow_lane

    async def held(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(cycle_callbacks, "run_slow_lane", held)
    await request("debug")
    await asyncio.wait_for(entered.wait(), 5)
    context, cycle = target.active_cycle, target.active_cycle_task
    fast_generation = target.fast.generation
    calls_before_fast = installed.call_log.calls.copy()
    try:
        target.fast = replace(target.fast, last_success_at=0)
        router._TARGET_REGISTRY.response_cache.invalidate(target.key)
        response = await asyncio.wait_for(request("debug"), 5)
        assert response.status_code == 200
        assert target.active_cycle is context
        assert target.active_cycle.session is context.session
        assert target.fast.generation == fast_generation + 1
        assert 'PhysicalServer_MemoryDIMMHealth{' in response.text
        assert installed.call_log.calls == calls_before_fast  # reuse System, no GET
        fast = json.loads(raw_file(tmp_path).read_text())
        common = next(r for r in fast["responses"] if r["resource"] == "Common")
        assert common["lane"] == "fast"
        assert common["source_lane"] == "slow"
        assert common["source_attempt"] == 1
    finally:
        release.set()
        await asyncio.wait_for(cycle, 5)
    slow = json.loads(raw_file(tmp_path, lane="slow").read_text())
    discovery = next(r for r in slow["responses"] if r["uri"] == common["uri"])
    assert common["body"] == discovery["body"]
    assert common["collected_at"] == discovery["collected_at"]
    assert all(r["lane"] == "slow" for r in slow["responses"])
    assert not any(r["resource"] == "Common" for r in slow["responses"])


@pytest.mark.anyio
@pytest.mark.parametrize("condition", ["http_admission", "refresh_admission", "slow_disabled"])
async def test_cached_response_survives_refresh_denial_or_disabled_slow(monkeypatch, tmp_path, condition):
    setup(monkeypatch, tmp_path, raw=False)
    _, target = await scrape("info")
    expected, _ = await scrape("info")
    registry = router._TARGET_REGISTRY
    target.slow = replace(target.slow, last_success_at=time.time() - 601)
    if condition == "http_admission":
        monkeypatch.setattr(registry.admission, "try_admit", lambda: False)
    elif condition == "refresh_admission":
        from redfish_collector.core.targets.refresh_context import GlobalRefreshAdmissionDeniedForTarget
        async def denied(*args, **kwargs):
            raise GlobalRefreshAdmissionDeniedForTarget()
        monkeypatch.setattr(router, "ensure_cycle", denied)
    else:
        target.slow_disabled = True
    response = await request()
    assert response.status_code == 200
    assert response.content == expected.content
    assert target.active_cycle is None


@pytest.mark.anyio
@pytest.mark.parametrize("cache_hit", [True, False])
async def test_failed_refresh_does_not_retry_on_every_scrape(monkeypatch, tmp_path, cache_hit):
    installed = setup(monkeypatch, tmp_path, raw=False)
    _, target = await scrape("info")
    expected, _ = await scrape("info")
    profile = router._resolve_profile("sample")
    profile = replace(profile, tuning=replace(profile.tuning, slow=replace(
        profile.tuning.slow, refresh_interval_seconds=120)))
    monkeypatch.setattr(router, "_resolve_profile", lambda config: profile)
    target.slow = replace(target.slow, last_success_at=time.time() - 121)
    previous = target.slow
    attempts = 0

    async def failing_slow(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise SlowLaneError("fixture collection failure")

    monkeypatch.setattr(cycle_callbacks, "run_slow_lane", failing_slow)
    await scrape("info")
    assert attempts == 1
    assert target.slow.last_failure_at is not None
    network_calls = installed.call_log.calls.copy()
    for _ in range(3):
        if not cache_hit:
            router._TARGET_REGISTRY.response_cache.invalidate(target.key)
        response, _ = await scrape("info")
        assert response.content == expected.content
        assert target.active_cycle is None
    assert attempts == 1
    assert installed.call_log.calls == network_calls
    assert target.slow.snapshot is previous.snapshot
    assert target.slow.last_success_at == previous.last_success_at
    assert target.slow.generation == previous.generation

    # Fast expiration still triggers Fast collection during Slow's cooldown.
    target.fast = replace(target.fast, last_success_at=0)
    fast_generation = target.fast.generation
    router._TARGET_REGISTRY.response_cache.invalidate(target.key)
    response, _ = await scrape("info")
    assert response.content == expected.content
    assert target.fast.generation == fast_generation + 1
    assert attempts == 1

    # The next eligible scrape retries; no background polling is required.
    target.slow = replace(target.slow, last_failure_at=time.time() - 121)
    response, _ = await scrape("info")
    assert response.content == expected.content
    assert attempts == 2
    assert target.slow.snapshot is previous.snapshot
