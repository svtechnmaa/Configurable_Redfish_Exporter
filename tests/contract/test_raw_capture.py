"""Fixture-only production router/cycle tests; no BMC or socket required."""
import asyncio
import copy
import json
from dataclasses import replace
from pathlib import Path

import pytest
import httpx2

from redfish_collector.main import app

from fixture_transport import install_fixture_transport, FixtureSession
from urllib.parse import urlsplit
from redfish_collector.core import rawCollector
from redfish_collector.core.debug.artifacts import DebugArtifactStore
from redfish_collector.core.security.containment import debug_artifact_dirname
from redfish_collector.routers import prometheus as router

FIXTURES = Path(__file__).parents[1] / "fixtures" / "redfish"
HOST = "192.0.2.55"


@pytest.fixture(autouse=True)
def reset():
    router._TARGET_REGISTRY = None
    router._VALIDATED_PROFILES = None
    router._DEBUG_ARTIFACT_STORE = None
    yield
    router._TARGET_REGISTRY = None
    router._VALIDATED_PROFILES = None
    router._DEBUG_ARTIFACT_STORE = None


def setup(monkeypatch, tmp_path, vendor="hpe_gen11", raw=True, normalized=False):
    installed = install_fixture_transport(monkeypatch, rawCollector, FIXTURES / vendor / "fixture.yml", host=HOST)
    router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
        root_directory=str(tmp_path), write_raw_data=raw, write_normalized_data=normalized,
    )
    return installed


async def scrape(level="debug", host=HOST):
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://testserver") as client:
        response = await client.get("/metrics", params={"serverAddress": host, "config": "sample", "loglevel": level})
    target = router._TARGET_REGISTRY.targets[(host, "sample")]
    if target.active_cycle_task:
        await target.active_cycle_task
    return response, target


def raw_file(tmp_path, host=HOST, lane="fast"):
    filename = "RawFastData.json" if lane == "fast" else "RawSlowData.json"
    return tmp_path / debug_artifact_dirname(host, "sample") / filename


def combined_capture(tmp_path):
    fast = json.loads(raw_file(tmp_path).read_text())
    slow = json.loads(raw_file(tmp_path, lane="slow").read_text())
    return {**fast, "responses": fast["responses"] + slow["responses"]}


@pytest.mark.anyio
@pytest.mark.parametrize("vendor", ["hpe_gen11", "hpe_gen10"])
async def test_raw_original_vendor_structure_and_no_extra_requests(monkeypatch, tmp_path, vendor):
    installed = setup(monkeypatch, tmp_path, vendor)
    # Add unmapped OEM data: raw must preserve it, normalized must not invent it.
    body = next(route.body for route in installed.routes.values()
                if isinstance(route.body, dict) and "Manufacturer" in route.body)
    body["Oem"] = {"Vendor": {"nested": [1, {"OriginalField": "value"}], "access_token": "secret"}}
    await scrape()
    captured = json.loads(raw_file(tmp_path).read_text())
    assert captured["contains_cached_responses"] is False
    assert captured["complete_target_snapshot"] is False
    system = next(r["body"] for r in captured["responses"] if "Manufacturer" in r["body"])
    assert system["Oem"]["Vendor"]["nested"] == body["Oem"]["Vendor"]["nested"]
    assert system["Oem"]["Vendor"]["access_token"] == "***REDACTED***"
    assert body["Oem"]["Vendor"]["access_token"] == "secret"
    assert any("@odata.id" in r["body"] for r in captured["responses"])
    assert {r["lane"] for r in captured["responses"]} == {"fast"}
    slow = json.loads(raw_file(tmp_path, lane="slow").read_text())
    assert {r["lane"] for r in slow["responses"]} == {"slow"}
    assert not raw_file(tmp_path).with_name("RawData.json").exists()
    calls = installed.call_log.calls.copy()
    warm, _ = await scrape()
    assert installed.call_log.calls == calls
    assert json.loads(raw_file(tmp_path).read_text()) == captured
    router._TARGET_REGISTRY = None
    router._DEBUG_ARTIFACT_STORE.write_raw_data = False
    installed.call_log.calls.clear()
    await scrape("info")
    normal_warm, _ = await scrape("info")
    assert installed.call_log.calls == calls
    assert warm.content == normal_warm.content


@pytest.mark.anyio
@pytest.mark.parametrize("raw,normalized,level", [
    (False, False, "debug"), (True, False, "info"), (False, True, "debug"),
    (True, True, "debug"), (True, False, "debug"),
])
async def test_activation_independence(monkeypatch, tmp_path, raw, normalized, level):
    setup(monkeypatch, tmp_path, raw=raw, normalized=normalized)
    from redfish_collector.core.debug import raw_capture
    original_redact = raw_capture._redact
    copies = []
    def tracked_redact(*args):
        copies.append(True)
        return original_redact(*args)
    monkeypatch.setattr(raw_capture, "_redact", tracked_redact)
    await scrape(level)
    assert bool(copies) == (raw and level == "debug")
    assert raw_file(tmp_path).exists() == (raw and level == "debug")
    assert raw_file(tmp_path, lane="slow").exists() == (raw and level == "debug")
    assert raw_file(tmp_path).with_name("NormalizedData.json").exists() == (normalized and level == "debug")


@pytest.mark.anyio
async def test_fast_slow_refresh_and_expired_snapshots(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    _, target = await scrape()
    for lane in ("fast", "slow"):
        original = json.loads(raw_file(tmp_path, lane=lane).read_text())
        other = raw_file(tmp_path, lane="slow" if lane == "fast" else "fast")
        other_bytes = other.read_bytes()
        other_mtime = other.stat().st_mtime_ns
        setattr(target, lane, replace(getattr(target, lane), last_success_at=0))
        router._TARGET_REGISTRY.response_cache.invalidate(target.key)
        await scrape()
        current = json.loads(raw_file(tmp_path, lane=lane).read_text())
        assert current["cycle_id"] != original["cycle_id"]
        assert {a["lane"] for a in current["attempts"]} == {lane}
        assert current["contains_cached_responses"] is False
        assert other.read_bytes() == other_bytes
        assert other.stat().st_mtime_ns == other_mtime


@pytest.mark.anyio
async def test_concurrent_targets_are_isolated(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    monkeypatch.setattr(FixtureSession, "_path_for", lambda self, url: urlsplit(url).path)
    original = FixtureSession._perform
    async def marked(self, method, url):
        response = await original(self, method, url)
        if method == "GET" and isinstance(response._spec.body, dict):
            response._spec = copy.deepcopy(response._spec)
            response._spec.body["CaptureTargetMarker"] = urlsplit(url).hostname
        return response
    monkeypatch.setattr(FixtureSession, "_perform", marked)
    await asyncio.gather(scrape(host=HOST), scrape(host="192.0.2.56"))
    first = json.loads(raw_file(tmp_path).read_text())
    second = json.loads(raw_file(tmp_path, "192.0.2.56").read_text())
    assert first["cycle_id"] != second["cycle_id"]
    for capture, host in ((first, HOST), (second, "192.0.2.56")):
        assert capture["responses"]
        assert {r["body"]["CaptureTargetMarker"] for r in capture["responses"]} == {host}
    assert "192.0.2.56" not in json.dumps(first)
    assert HOST not in json.dumps(second)


@pytest.mark.anyio
async def test_write_failure_never_fails_metrics(monkeypatch, tmp_path, caplog):
    setup(monkeypatch, tmp_path)
    def fail(*args, **kwargs):
        raise PermissionError(13, "secret-path")
    monkeypatch.setattr(router._DEBUG_ARTIFACT_STORE, "write", fail)
    result, _ = await scrape()
    assert 'PhysicalServer_Query{ServerAddress="192.0.2.55"} 1.0' in result.content.decode()
    assert "artifact=RawFastData.json" in caplog.text
    assert "artifact=RawSlowData.json" in caplog.text
    assert "errno=EACCES" in caplog.text
    assert "secret-path" not in caplog.text


@pytest.mark.anyio
@pytest.mark.parametrize("starter,follower,expected", [("info", "debug", False), ("debug", "info", True)])
async def test_concurrent_follower_cannot_change_cycle_opt_in(monkeypatch, tmp_path, starter, follower, expected):
    from redfish_collector.core.targets import cycle_callbacks
    setup(monkeypatch, tmp_path)
    entered, release, joined = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original_lane = cycle_callbacks.run_fast_lane
    original_ensure = router.ensure_cycle
    calls = 0

    async def held_lane(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original_lane(*args, **kwargs)

    async def ensure(*args, **kwargs):
        nonlocal calls
        result = await original_ensure(*args, **kwargs)
        calls += 1
        if calls == 2:
            joined.set()
        return result

    monkeypatch.setattr(cycle_callbacks, "run_fast_lane", held_lane)
    monkeypatch.setattr(router, "ensure_cycle", ensure)
    first = asyncio.create_task(scrape(starter))
    await asyncio.wait_for(entered.wait(), 5)
    second = asyncio.create_task(scrape(follower))
    await asyncio.wait_for(joined.wait(), 5)
    release.set()
    await asyncio.gather(first, second)
    assert raw_file(tmp_path).exists() == expected


@pytest.mark.anyio
async def test_partial_fetch_failure_is_reported_without_losing_raw(monkeypatch, tmp_path):
    installed = setup(monkeypatch, tmp_path)
    route = next(route for path, route in installed.routes.items() if path.endswith("/Memory"))
    route.status = 404
    response, _ = await scrape()
    assert response.status_code == 200
    captured = json.loads(raw_file(tmp_path, lane="slow").read_text())
    assert captured["responses"]
    assert sum(a["failed_requests"] for a in captured["attempts"]) > 0
    assert not captured["complete_target_snapshot"]


@pytest.mark.anyio
async def test_attempt_cap_persists_truncation_without_changing_collection(monkeypatch, tmp_path):
    from redfish_collector.core.targets import cycle_callbacks
    from redfish_collector.core.debug.raw_capture import RawCapture
    setup(monkeypatch, tmp_path)
    def full_capture(*args):
        capture = RawCapture(*args)
        capture.attempts = [{"id": n} for n in range(32)]
        capture.write()
        return capture
    monkeypatch.setattr(cycle_callbacks, "RawCapture", full_capture)
    response, _ = await scrape()
    assert 'PhysicalServer_Query{ServerAddress="192.0.2.55"} 1.0' in response.content.decode()
    assert json.loads(raw_file(tmp_path).read_text())["truncated"]


@pytest.mark.anyio
@pytest.mark.parametrize("legacy", [False, True])
async def test_schema_resource_names_and_jsonpath(monkeypatch, tmp_path, legacy):
    from jsonpath_ng.ext import parse
    from redfish_collector.core.schema.loader import load_schema_file
    from redfish_collector.core.targets import cycle_callbacks
    installed = setup(monkeypatch, tmp_path, vendor="hpe_gen10")
    if legacy:
        original = cycle_callbacks.bootstrap_and_select
        schema = load_schema_file(FIXTURES.parent / "legacy_reference_schemas" / "schemas" / "HPEProLiantGen10.yml")
        async def select_legacy(*args, **kwargs):
            context, body, _ = await original(*args, **kwargs)
            return context, body, schema
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", select_legacy)
    await scrape()
    data = combined_capture(tmp_path)
    assert all("resource" in record for record in data["responses"])
    assert any(record["resource"] is None for record in data["responses"])
    if legacy:
        storage_network = ("EthernetInterface", "ArrayController", "ArrayController.PhysicalDrive")
    else:  # canonical names since PR #44 (issue #43)
        storage_network = ("NetworkAdapter", "Storage", "Storage.PhysicalDrive", "Storage.LogicalVolume")
    for resource in ("Common", "MemoryDIMM", "Processor", *storage_network, "Thermal", "Power"):
        matches = parse(f"$.responses[?(@.resource == '{resource}')].body").find(data)
        assert matches, resource
    assert parse("$.responses[?(@.resource == 'MemoryDIMM')].body.CapacityMiB").find(data)
    memory = [r for r in data["responses"] if r["resource"] == "MemoryDIMM"]
    assert any("Members" in r["body"] for r in memory)
    assert any("CapacityMiB" in r["body"] for r in memory)
    if not legacy:
        for resource in ("Thermal.Fans", "Thermal.Temperatures", "Power.PowerSupplies"):
            assert parse(f"$.responses[?(@.resource == '{resource}')].body").find(data)
        common = next(r for r in data["responses"] if r["resource"] == "Common")
        discovery = next(r for r in data["responses"] if r["resource"] is None and r["uri"] == common["uri"])
        assert common["collected_at"] == discovery["collected_at"]
        assert common["body"] == discovery["body"]
    calls = installed.call_log.calls.copy()
    enabled, _ = await scrape()
    router._TARGET_REGISTRY = None
    router._DEBUG_ARTIFACT_STORE.write_raw_data = False
    installed.call_log.calls.clear()
    await scrape("info")
    disabled, _ = await scrape("info")
    assert installed.call_log.calls == calls
    assert enabled.content == disabled.content


@pytest.mark.anyio
async def test_lane_completion_never_rewrites_other_artifact(monkeypatch, tmp_path):
    # Initial cold cycles intentionally gate Slow on the first Fast result.
    held_lane = "slow"
    from redfish_collector.core.targets import cycle_callbacks
    setup(monkeypatch, tmp_path)
    entered, release, written = asyncio.Event(), asyncio.Event(), asyncio.Event()
    other = "slow" if held_lane == "fast" else "fast"
    original_run = getattr(cycle_callbacks, f"run_{held_lane}_lane")
    original_write = router._DEBUG_ARTIFACT_STORE.write

    async def held(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original_run(*args, **kwargs)

    def record_write(server, config, filename, data, **kwargs):
        result = original_write(server, config, filename, data, **kwargs)
        if filename == raw_file(tmp_path, lane=other).name:
            written.set()
        return result

    monkeypatch.setattr(cycle_callbacks, f"run_{held_lane}_lane", held)
    monkeypatch.setattr(router._DEBUG_ARTIFACT_STORE, "write", record_write)
    task = asyncio.create_task(scrape())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        await asyncio.wait_for(written.wait(), 5)
        path = raw_file(tmp_path, lane=other)
        content, mtime = path.read_bytes(), path.stat().st_mtime_ns
        assert not raw_file(tmp_path, lane=held_lane).exists()
    finally:
        release.set()
        await asyncio.wait_for(task, 5)
    assert path.read_bytes() == content
    assert path.stat().st_mtime_ns == mtime
    assert raw_file(tmp_path, lane=held_lane).exists()
