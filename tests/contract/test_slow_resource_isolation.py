"""Production reproduction (fixture transport only — no BMC, synthetic
credentials): a chassis member link with a trailing slash made the
`{{ chassis_uri }}/NetworkAdapters` template request
`/redfish/v1/Chassis/1//NetworkAdapters`; that HTTP 404 failed the whole
Slow lane and all six Slow components disappeared.

Drives the production path: /metrics -> registry -> refresh cycle ->
bootstrap -> v2 executor -> bounded_fetch -> fixture transport.
"""
import json
import logging
from dataclasses import replace

import pytest

from fixture_transport import RouteSpec
from redfish_collector.core.schema import pipeline
from redfish_collector.core.targets import cycle_callbacks
from redfish_collector.core.targets.request_execution import RequestExecutionError
from redfish_collector.routers import prometheus as router
from test_multi_profile_timing import P1, P2, query_ok, scrape, start
from test_profile_timing_isolation import TIMING_1, TIMING_2, observed
from test_raw_capture import HOST, reset  # noqa: F401 - autouse registry reset

SLOW_COMPONENTS = ("Storage", "MemoryDIMM", "NetworkAdapter", "Processor", "Thermal", "Power")
GOOD = "/redfish/v1/Chassis/1/NetworkAdapters"
BAD = "/redfish/v1/Chassis/1//NetworkAdapters"


def trailing_slash_chassis(installed):
    """The BMC returns its chassis member link with a trailing slash and
    (like the production BMC) answers 404 for the double-slash path."""
    installed.routes["/redfish/v1/Chassis"].body["Members"] = [{"@odata.id": "/redfish/v1/Chassis/1/"}]
    installed.routes[BAD] = RouteSpec(status=404, body={"error": "fixture not found"})


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def present(target):
    return {name for name in SLOW_COMPONENTS if target.slow.snapshot and target.slow.snapshot.get(name)}


@pytest.fixture
def two_profiles(monkeypatch, tmp_path):
    return start(monkeypatch, tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})


@pytest.mark.anyio
async def test_i1_trailing_slash_chassis_uri_requests_single_slash_path(two_profiles, caplog):
    trailing_slash_chassis(two_profiles)
    caplog.set_level(logging.WARNING)
    response, target = await scrape("profile2")
    assert query_ok(response)
    assert two_profiles.call_log.count(GOOD) == 1
    assert two_profiles.call_log.count(BAD) == 0
    assert target.slow.generation == 1 and target.slow.last_error is None
    assert present(target) == set(SLOW_COMPONENTS)
    assert not events(caplog, "slow_collection_failed")


@pytest.mark.anyio
async def test_i2_correct_uri_still_404_optional_resource_omitted(two_profiles, caplog):
    trailing_slash_chassis(two_profiles)
    two_profiles.routes[GOOD] = RouteSpec(status=404, body={"error": "fixture not found"})
    caplog.set_level(logging.WARNING)
    response, target = await scrape("profile2")
    assert query_ok(response)  # Common usable, target stays up
    assert target.slow.generation == 1 and target.slow.is_usable() and target.slow.last_error is None
    assert present(target) == set(SLOW_COMPONENTS) - {"NetworkAdapter"}
    assert not target.slow.snapshot.get("NetworkAdapter")
    assert not events(caplog, "slow_collection_failed")
    omitted = events(caplog, "optional_resource_omitted")
    assert [(r.target, r.profile, r.lane, r.resource, r.http_status) for r in omitted] == [
        (HOST, "profile2", "slow", "NetworkAdapter", 404)]
    json.loads(omitted[0].getMessage().split(": ", 1)[1])


@pytest.mark.anyio
async def test_c_partial_publication_advances_generation_and_serves_warm_scrapes(two_profiles):
    two_profiles.routes[GOOD] = RouteSpec(status=404, body={})
    _, target = await scrape("profile1")
    assert target.slow.generation == 1
    registry = router._TARGET_REGISTRY
    await scrape("profile1")  # warm scrape repopulates the response cache from the partial snapshot
    assert registry.response_cache.get((HOST, "profile1")) is not None


@pytest.mark.anyio
async def test_d_required_resource_404_fails_the_slow_lane(two_profiles, monkeypatch, caplog):
    two_profiles.routes[GOOD] = RouteSpec(status=404, body={})
    original = pipeline.collect_v2_resources

    async def required_network_adapter(schema, **kwargs):
        resources = dict(schema.resources)
        resources["NetworkAdapter"] = replace(resources["NetworkAdapter"], required=True)
        return await original(replace(schema, resources=resources), **kwargs)

    monkeypatch.setattr(pipeline, "collect_v2_resources", required_network_adapter)
    caplog.set_level(logging.WARNING)
    response, target = await scrape("profile1")
    assert query_ok(response)  # a required Slow failure never touches Fast/Query
    assert target.slow.snapshot is None and target.slow.generation == 0 and target.slow.last_error
    failed = events(caplog, "slow_collection_failed")
    assert len(failed) == 1
    assert failed[0].root_error_type == "ClientResponseError"
    assert not events(caplog, "optional_resource_omitted")


@pytest.mark.anyio
async def test_e_optional_child_404_keeps_parent_and_siblings(two_profiles, caplog):
    two_profiles.routes["/redfish/v1/Chassis/1/NetworkAdapters/DA000000/Ports"] = RouteSpec(status=404, body={})
    caplog.set_level(logging.WARNING)
    _, target = await scrape("profile1")
    # The 404 strategy falls back to the schema's `hpe-inline` strategy (no
    # inline ports here), so nothing is omitted and nothing is reported.
    assert not events(caplog, "optional_resource_omitted")
    assert not events(caplog, "slow_collection_failed")
    assert target.slow.generation == 1
    assert present(target) == set(SLOW_COMPONENTS)
    adapters = target.slow.snapshot["NetworkAdapter"]
    assert [a["Id"] for a in adapters] == ["DA000000"]
    assert adapters[0].get("PhysicalPort", []) == []


@pytest.mark.anyio
async def test_b_child_strategy_falls_back_after_404(two_profiles):
    routes = two_profiles.routes
    ports = routes["/redfish/v1/Chassis/1/NetworkAdapters/DA000000/Ports"]
    adapter = routes["/redfish/v1/Chassis/1/NetworkAdapters/DA000000"].body
    adapter["NetworkPorts"] = {"@odata.id": "/redfish/v1/Chassis/1/NetworkAdapters/DA000000/NetworkPorts"}
    routes["/redfish/v1/Chassis/1/NetworkAdapters/DA000000/NetworkPorts"] = ports
    routes["/redfish/v1/Chassis/1/NetworkAdapters/DA000000/Ports"] = RouteSpec(status=404, body={})
    _, target = await scrape("profile1")
    assert target.slow.generation == 1
    assert two_profiles.call_log.count("/redfish/v1/Chassis/1/NetworkAdapters/DA000000/NetworkPorts") == 1
    assert [p["Id"] for p in target.slow.snapshot["NetworkAdapter"][0]["PhysicalPort"]] == ["1"]


@pytest.mark.anyio
@pytest.mark.parametrize("status", [401, 403])
async def test_f_slow_resource_session_status_is_not_omitted(two_profiles, caplog, status):
    two_profiles.routes[GOOD] = RouteSpec(status=status, body={})
    caplog.set_level(logging.WARNING)
    response, target = await scrape("profile1")
    assert query_ok(response)
    assert target.slow.snapshot is None and target.slow.generation == 0
    assert not events(caplog, "optional_resource_omitted")
    failed = events(caplog, "slow_collection_failed")
    assert len(failed) == 1 and failed[0].root_error_type == "ClientResponseError"
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "fixture-pass-profile1" not in text and "fixture-user-profile1" not in text


@pytest.mark.anyio
async def test_f_foreign_host_member_link_still_fails_closed(two_profiles, caplog):
    two_profiles.routes[GOOD].body["Members"] = [{"@odata.id": "https://evil.example/redfish/v1/Chassis/1/NetworkAdapters/X"}]
    caplog.set_level(logging.WARNING)
    _, target = await scrape("profile1")
    assert target.slow.snapshot is None and target.slow.generation == 0
    assert [r.root_error_type for r in events(caplog, "slow_collection_failed")] == ["SameTargetViolation"]
    assert not events(caplog, "optional_resource_omitted")


@pytest.mark.anyio
async def test_g_fast_lane_fetch_is_not_translated(two_profiles, monkeypatch):
    """Fast collects only Common, the target-up signal: a resource HTTP
    failure there keeps its existing lane-failure semantics."""
    two_profiles.routes[GOOD] = RouteSpec(status=404, body={})
    seen = []
    original = cycle_callbacks.run_fast_lane

    async def probing_fast(*args, **kwargs):
        try:
            await kwargs["fetch"](GOOD)
        except Exception as exc:  # noqa: BLE001 - recorded for the assertion
            seen.append(type(exc))
        return await original(*args, **kwargs)

    monkeypatch.setattr(cycle_callbacks, "run_fast_lane", probing_fast)
    response, _ = await scrape("profile1")
    assert query_ok(response)
    assert seen == [RequestExecutionError]


@pytest.mark.anyio
@pytest.mark.parametrize("order", [("profile1", "profile2"), ("profile2", "profile1")])
async def test_h_two_profiles_same_bmc_uri_fix_and_isolation(two_profiles, caplog, order):
    trailing_slash_chassis(two_profiles)
    two_profiles.routes[GOOD] = RouteSpec(status=404, body={})
    caplog.set_level(logging.WARNING)
    targets = {}
    for config in order:
        response, targets[config] = await scrape(config)
        assert query_ok(response)
    assert observed(targets["profile1"]) == P1 and observed(targets["profile2"]) == P2
    for target in targets.values():
        assert target.slow.generation == 1
        assert present(target) == set(SLOW_COMPONENTS) - {"NetworkAdapter"}
    assert targets["profile1"].slow.snapshot is not targets["profile2"].slow.snapshot
    assert list(router._TARGET_REGISTRY.bmc_coordinators) == [HOST]
    assert two_profiles.call_log.count(BAD) == 0
    omitted = events(caplog, "optional_resource_omitted")
    assert sorted(r.profile for r in omitted) == ["profile1", "profile2"]
    assert not events(caplog, "slow_collection_failed")
    for config in order:
        await scrape(config)
    cache = router._TARGET_REGISTRY.response_cache
    assert cache.get((HOST, "profile1")) is not None and cache.get((HOST, "profile2")) is not None
